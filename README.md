# ACME DNS-01 双权威 DNS 编排

同一校验域名可以同时挂着多笔证书订单；每笔订单的 DNS-01 TXT 值必须一直保留，
直到所有用到它的订单都结束。本仓库实现这套编排，并提供两台独立的权威 DNS
节点（FastAPI 控制面 + dnslib 数据面），用 Docker Compose 一键起三份服务。

## 结构

```
app/dns_node.py    一台权威 DNS 节点：dnslib UDP/TCP 服务 + POST /zone 控制面
app/planner.py     编排器：订单、发布、就绪探测、重试、合并发布
scripts/demo.py    通过 HTTP API 演示：节点不同步、节点下发失败、迟到旧更新、合并发布
tests/             端到端测试（真实 DNS socket + 真实 HTTP）
```

### 编排器 API（默认 `http://127.0.0.1:8000`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/orders` | `{order_id, name, txt_value}` 登记订单；相同订单重复登记幂等返回 200 |
| GET | `/orders?status=open` | 列出订单 |
| GET | `/orders/{id}` | 单笔订单 |
| GET | `/orders/{id}/readiness` | 查两台 DNS 的实际 TXT；都含该值才 `ready=true`，否则 `missing_nodes` 指明是哪台 |
| POST | `/orders/{id}/close` | 结束订单；只撤下其他未结束订单用不到的值 |
| POST | `/retry` | 按**当前未结束订单**重新下发，绝不回放旧快照 |
| POST | `/publish` | 立即下发当前待同步的域名 |
| POST | `/mode` | `{mode: immediate|coalesced, coalesce_ms}` 逐次发布 / 短暂合并连续变更 |
| GET | `/state` | 订单、期望值、每台节点的确认情况与发布事件 |

### 节点 API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/zone` | `{name, values, ttl, generation}` 用完整值集替换该名记录；回显实际落地的 `generation` 与节点 `version`，同值重复推送返回 `noop` 且不增 `version` |
| GET | `/zone` | zone 快照：每个校验名含 `values`、已落地 `generation`、`ttl`；已撤下（值为空）的名字也保留，供编排器核对撤下版本 |
| GET | `/health` | 健康信息 |
| POST | `/admin/fail?after=N` | 演示/测试钩子：接受 N 次后开始返回 503（`-1` 关闭） |
| POST | `/admin/delay?ms=N` | 演示/测试钩子：把后续下发延迟 N 毫秒应用（`0` 关闭），HTTP 202 表示已接收但尚未落地，编排器不会据此确认 |

DNS 数据面在容器内是 53/udp 和 53/tcp；宿主机映射为 ns1 `5301`、ns2 `5302`。

## 关键语义

- **共享校验域名的值不提前删除**：每次发布的值 = 所有 `open` 订单在该名下的
  值的并集。结束订单后重算并集，只撤下没有其他 open 订单引用的值。
- **就绪以 DNS 实际结果为准**：`/readiness` 直接向两台 DNS 发 TXT 查询（UDP，
  被截断则走 TCP），只有两台都查到该订单的 TXT 值才报可校验；否则列出
  `missing_nodes` 与原因（无记录 / 只有别的值 / 不可达）。就绪判定与下发确认
  是两件事：前者只看 DNS 应答，后者按**节点 + 校验名 + 实际落地 generation**核对。
- **确认按版本，不按值相等**：即使新旧 TXT 值集完全一样（例如撤下的只是另一个
  订单同值的引用，或撤下最后一个值），编排器也只在节点上报该名校验名已应用
  目标 generation 后才清待办；`/state` 的 `nodes[].confirmed` 展示每台节点已确认
  的值与版本。节点的 `GET /zone` 会保留已撤下名字的 generation，所以空值撤下也能
  被对账确认。
- **异步落地与故障恢复靠对账补确认**：节点延迟应用时先回 HTTP 202，编排器不确认；
  之后无论是 `/readiness`、`/publish` 还是 `/retry`，都会先拉节点 `GET /zone`
  对账，发现目标版本确已落地就只补确认、不再重发（节点不会重写记录）。节点拒收
  （503/不可达）期间下发保持待办，恢复后一次普通 `/publish` 即补齐。
- **重复发布不重写、不增版本计数**：节点对同 generation 重复推送、或同值的新
  generation 推送返回 `noop`，记录不重写，`version` 仅在记录集真实变化时 +1。
- **迟到旧更新不能覆盖新记录**：每次发布携带单调递增的 `generation`；节点按
  **同名** 记录比较，较旧的 generation 返回 `stale` 并丢弃（撤下后 `_name_gen`
  仍保留，旧更新无法把已撤下的值带回来）。不同名的更新互不影响。
  节点还支持延迟应用，用来复现"旧更新迟到"。
- **单台失败不影响另一台**：下发逐台进行并各自记录确认状态。一台 503 时另一台
  已生效的记录照常可查，`/readiness` 会准确指出失败的那台。`/retry` 按当前
  open 订单重新下发（含刚结束订单的撤下动作），不会复活已撤下的值。
- **逐次 / 合并发布**：`immediate` 每次变更立即下发；`coalesced` 在
  `coalesce_ms` 窗口内合并连续变更（防抖，窗口内再有变更会重置计时），
  窗口结束一次性下发。

## 运行

### Docker Compose

```bash
docker compose up --build -d
# 编排器 http://127.0.0.1:8000/docs ，ns1 http://127.0.0.1:8053 ，ns2 http://127.0.0.1:8054
python scripts/demo.py            # 默认指向上面三个地址
```

### 不用 Docker（本机 Python）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m app.dns_node --node ns1 --dns-port 5301 --api-port 8053 &
python -m app.dns_node --node ns2 --dns-port 5302 --api-port 8054 &
NODE1_API=http://127.0.0.1:8053 NODE1_DNS=127.0.0.1:5301 \
NODE2_API=http://127.0.0.1:8054 NODE2_DNS=127.0.0.1:5302 \
python -m app.planner &
python scripts/demo.py
```

### 测试

```bash
pip install -r requirements.txt pytest
pytest -q
```

## 演示脚本覆盖

`scripts/demo.py` 依次演示并自检：

1. 同一 `_acme-challenge.demo.example.com` 下两笔订单，两台节点都能查到各自值。
2. 让 ns2 延迟应用：`/readiness` 报不可校验且只列 ns2，同时显示 ns1 已生效。
3. 结束其中一笔：另一笔的值仍在两台节点上，仍可校验。
4. ns2 拒绝下发：ns1 继续服务，`/readiness` 指出 ns2；恢复后 `/retry` 使两台收敛。
5. 完整复现"延迟加 B → 拒收撤下 → 恢复后 `/readiness` 不误确认 → `/publish`
   补齐撤下 → 迟到更新无法复活 B"，并核对 `/state` 中每台节点的确认版本。
6. 直接向节点发送旧 generation：返回 `stale`，新记录保持不变。
7. 切到 `coalesced` 模式登记新订单：窗口结束一次下发，两台节点都可查。

## 已知限制

- 两台节点的 zone 是内存态，进程重启即清空；没有持久化或真正的 zone transfer。
- 编排器与节点的控制面没有鉴权（用于本地演示）。
- `/admin/fail` 与 `/admin/delay` 是演示钩子，会改变节点行为，生产部署应移除。
- 没有实现 TXT 值的逐字符 ACME 校验（如 digest 大小写），只做原值比对。
- 合并发布的定时器是进程内的；进程崩溃会丢失未下发的合并批次。
- 未做多编排器实例的分布式协调（单实例假设）。
