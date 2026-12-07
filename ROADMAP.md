# 后续功能优化

## 优先处理

- [ ] **补充集群槽迁移测试。** 在实际槽迁移期间验证 `ASK` 到 `MOVED` 的切换、重试等待取消，以及已绑定的流水线和事务仍在选定节点执行。[重定向测试](test/redix/cluster_retry_test.go) · [集群测试](test/redix/cluster_test.go)
- [ ] **完善 RESP3 push 的读取。** 普通命令入口会在写入前拒绝订阅和退订命令，订阅确认由独占连接的 `PubSubReceiver` 接收。后续让普通命令和流水线共用回复读取规则，明确区分普通回复、订阅确认和异步 push。[查询入口](conn.go) · [流水线](pipe.go) · [RESP3](resp3.go) · [Pub/Sub](pubsub.go)

## 随使用场景补齐

- [ ] **集群全量扫描。** 增加遍历主节点的 `SCAN` 入口，分别保存每个节点的游标，并明确扫描期间拓扑变化的处理方式。当前 `Cmd.Scan(...).Exec(conn)` 只扫描所连接的节点。[集群](cluster.go)
- [ ] **Sentinel 连接入口。** 支持发现当前主节点，并在主节点切换后重新获取连接。验证故障切换后的连接池恢复。[连接池](pool.go)
- [ ] **Pub/Sub 恢复与事件分发。** 优先考虑可选的断线重订阅。通用异步 push 交付，以及同一条 RESP3 连接上的查询与事件分发，按实际需求补充。[Pub/Sub](pubsub.go)
- [ ] **补齐 `Value` 对复杂 RESP3 回复的访问。** 当前 `Value.AsArray()` 可遍历数组与 Map，任意嵌套位置的 Set 和 Push 缺少同等的公开遍历入口。顶层 Attributes 会在读取时去除，嵌套 Attributes 也缺少公开的解包接口。补齐这些能力后，调用方可以遍历 Lua、模块和动态命令返回的混合结构。[Value](value.go) · [RESP3](resp3.go)

## 暂缓

- 跨槽批量命令由业务层按槽拆分并合并结果，可使用 `Slot` 和 `SplitBySlot`。
- `GetStruct` 保留为后续选项。当前通过 `GetMap`、元组或 `Value` 获取数据后，由业务层完成结构体映射。

## 已完成

- [x] **补齐集群键定位与重定向。** `FCALL` 和 `FCALL_RO` 按首个声明的键路由，零键调用使用无键路由。普通命令在首次绑定时可跟随重定向，显式 `Bind` 后仍固定在选定节点。`MOVED` 更新槽映射，`ASK` 只临时执行当前命令，并在取消导致交换未完成时丢弃可能残留 `ASKING` 状态的连接。Cmd、Lua、Stream 和 Pub/Sub 各自保留执行路径。[命令路由](cluster_conn.go) · [重定向](cluster_retry.go) · [拓扑刷新](cluster_topology.go)
