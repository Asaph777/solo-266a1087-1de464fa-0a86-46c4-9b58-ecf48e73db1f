# 冷库温度采样服务

冷库旧温控器的特点：收到一条 UDP 查询只回一条温度数据，**回包里没有请求编号**。
因此响应只能按「本地端口 + 设备地址」二元组匹配到请求，本服务的端口池正是围绕这个约束实现的。

## 组成

| 服务 | 说明 |
| --- | --- |
| `api` | FastAPI 采样服务，从固定 UDP 端口池发查询 |
| `thermostat-1` / `thermostat-2` | 模拟的旧温控器，应答延迟可调 |

## 启动

```bash
docker compose up --build
```

API 监听 `http://127.0.0.1:8000`（交互文档在 `/docs`）。

## API

| 接口 | 说明 |
| --- | --- |
| `GET /sample?device=thermostat-1` | 采样。`200` 返回温度；`404` 未知设备；`409` 该设备无可用端口（忙，立即返回）；`504` 查询超时 |
| `GET /devices` | 设备列表 |
| `GET /pool` | 端口池状态：`current_ports`（当前清单）与 `draining_ports`（已移出清单但仍未释放的旧端口），调试/放行规则用 |
| `PUT /pool` | 换表：提交新的本地 UDP 端口清单，见下文 |
| `GET /healthz` | 健康检查 |

成功响应示例：

```json
{"device": "thermostat-1", "temperature": -18.13, "unit": "celsius", "port": 5002, "latency_ms": 201.3}
```

### 换表 `PUT /pool`

值班员提交新的本地端口清单，服务按清单绑定端口：

```bash
curl -X PUT http://127.0.0.1:8000/pool \
  -H 'Content-Type: application/json' \
  -d '{"ports": [5001, 5002, 5011]}'
# ports 也可以写成 "5001-5002,5011"（与 PORT_POOL 语法相同）
```

成功（`200`）响应：

```json
{"ports": [5001, 5002, 5011], "added": [5011], "removed": [5003, 5004, 5005], "draining": [5003, 5004]}
```

- 清单外的新端口在生效前逐个绑定；**只要有一个绑定失败，本次新绑定的端口全部释放，原清单继续使用**，接口返回 `409`。
- 换表**不等旧查询结束**。已发出的查询留在原端口，等应答或超时。
- 生效后**新查询只用新清单**；移出清单的旧端口进入 `draining_ports`，在**最后一笔旧查询结束后**释放（关闭 socket）。
- 清单本身不可用（空、越界、非整数）时返回 `422`，端口池不受影响。
- 同一份清单重复提交是空操作，不影响在途查询。

`GET /pool` 的响应结构（每个端口条目都带 `state`、`in_flight`、`quarantined`、计数）：

```json
{
  "query_timeout_seconds": 1.0,
  "quarantine_seconds": 8.0,
  "current_ports": [{"port": 5001, "state": "current", "in_flight": [], "quarantined": [], "...": "..."}],
  "draining_ports": [{"port": 5003, "state": "draining", "in_flight": ["thermostat-1"], "quarantined": [], "...": "..."}]
}
```

值班员据此撤防火墙规则：端口出现在 `current_ports` 时保留放行；只出现在 `draining_ports` 说明还有旧查询在途，**等它从这里消失后再撤**；两边都没有的端口可以直接撤掉。

## 端口池语义

1. **一个端口可同时查不同设备**——回包按源地址区分。
2. **同一设备的在途查询必须用不同端口**——同一端口上同一设备的两条回包无法区分。
3. **查询超时后进入隔离期**：在可配置的隔离期内，丢弃该设备发往原端口的迟到回包，并暂停用该端口查它；**其他设备照常使用这个端口**。
4. 该设备没有任何可用端口时**立即返回 409（忙）**，不排队。

换表时的额外语义：

5. 隔离状态按 `(端口, 设备)` 记录，与清单无关。**旧端口重新加入清单时，仍在途的查询和尚未到期的超时隔离继续有效**；隔离仍然只影响原来的设备。端口在移出清单且无在途查询时立即释放，但隔离记录会保留到到期，重新加入后恢复。
6. 端口若在移出清单后、最后一笔旧查询结束前重新加入，会沿用原 socket 和原在途查询。

> 注意：隔离期应配置得比温控器最大应答延迟更长，否则迟到的回包可能在隔离期结束后到达，被误认为新查询的响应（无请求编号协议的固有限制）。

## 配置（api 服务环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DEVICES` | 两个本地模拟器 | JSON：`{"名字": "主机:端口"}` |
| `PORT_POOL` | `5001-5005` | **初始**端口清单，支持 `5001-5005` 或 `5001,5003` 写法；运行中用 `PUT /pool` 换表 |
| `QUERY_TIMEOUT_SECONDS` | `2.0` | 查询超时 |
| `QUARANTINE_SECONDS` | `30.0` | 超时后的隔离期 |

compose 中演示值为超时 `1.0s`、隔离 `8.0s`。

换表用的端口必须在容器上可达：compose 把 `5001-5013/udp` 发布到宿主机，并保持该范围覆盖 `PORT_POOL` 与换表时提交的端口。换到未发布的范围时，容器能绑定端口，但宿主机上的放行/转发会不通。

## 模拟温控器

环境变量：`LISTEN_PORT`、`RESPONSE_DELAY_SECONDS`（应答延迟）、`RESPONSE_JITTER_SECONDS`（抖动）、`TEMP_BASE`、`TEMP_VAR`。

运行时可向温控器 UDP 端口发控制命令调整延迟（compose 已把 9101/9102 映射到宿主机）：

```bash
# 把 thermostat-1 的应答延迟改为 5 秒（触发 API 超时与隔离）
python3 -c "import socket; s=socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.sendto(b'SET_DELAY 5', ('127.0.0.1', 9101)); print(s.recvfrom(64)[0])"
```

控制命令：`SET_DELAY <秒>`、`GET_DELAY`、`PING`。其他任意报文都视为温度查询。

## 手动验证

```bash
curl 'http://127.0.0.1:8000/sample?device=thermostat-1'

# 并发打满同一设备（池 5 个端口：5 个成功，其余 409）
seq 10 | xargs -P10 -I{} curl -s -o /dev/null -w '%{http_code}\n' \
  'http://127.0.0.1:8000/sample?device=thermostat-1'

# 换表：新清单立即服务新查询，旧端口在最后一笔旧查询结束后释放
curl -X PUT http://127.0.0.1:8000/pool -H 'Content-Type: application/json' \
  -d '{"ports": [5011, 5012, 5013]}'
curl 'http://127.0.0.1:8000/pool'

# 把 thermostat-1 延迟调到 5s -> 采样返回 504，随后查看 /pool 中的隔离状态
curl 'http://127.0.0.1:8000/pool'
```

## 测试

```bash
# 端口池单元测试（纯标准库，不需要部署、不需要 FastAPI）
python3 tests/test_pool.py

# 部署运行后的端到端冒烟测试
python3 scripts/smoke_test.py
```

`tests/test_pool.py` 覆盖：换表新增/移除端口、新查询只用新清单、绑定失败回滚、换表不等在途查询、
移出端口在最后一笔查询后释放、`current_ports`/`draining_ports` 区分、在途查询时重新加入端口、
隔离状态跨换表保留且只影响原设备、非法清单拒绝。

`scripts/smoke_test.py` 覆盖：基本采样、未知设备 404、同设备并发受池大小限制（超出即 409）、
超时转 504 并记录隔离、隔离期内其他设备正常、同设备换端口可用、迟到回包被丢弃、隔离期结束后恢复、
换表后新查询只用新清单、换表不等在途查询、移出端口在最后一笔查询后释放、
隔离跨移出/重新加入保留且只影响原设备。

可选环境变量：`API_BASE`、`PORT_POOL`（服务初始清单，默认 `5001-5005`）、
`RELOAD_PORTS`（换表测试用的清单，默认 `5011-5013`）。

## 说明与限制

- 设备地址在 API 启动时解析一次并固定（回包按源地址匹配）；设备容器重建导致 IP 变化时需重启 api。
- 端口池状态和当前清单在进程内存中，api 只能单 worker 运行；换表也只作用在该进程，重启后回到 `PORT_POOL`。
- 两个设备名解析到同一 `IP:端口` 时会被视为同一设备（共享在途/隔离状态）。
- 换表只注销本地端口，**不会自动修改防火墙**：宿主机/网络侧的放行规则仍由值班员根据 `/pool` 增删。
