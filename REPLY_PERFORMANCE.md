# Redis 回复解析的理论开销对比

**redix 的主要收益是省去通用回复的逐元素装箱、接口容器和解箱。** 收到数组、Map 或嵌套回复时，redix 保留 RESP 字节，调用方选定目标类型后再转换。这个差异相对原版 redigo 和 go-redis 的通用命令最明显。go-redis 的专用命令常常直接解码为具体类型，处理标量和固定结构时，要比较的是字节复制、遍历次数和实际分配。 [redix 的 RESP 读取](resp2.go#L38) · [redigo 的通用回复读取](https://github.com/gomodule/redigo/blob/v1.9.3/redis/conn.go#L628-L682) · [go-redis 的通用与专用解码](https://github.com/redis/go-redis/blob/v9.24.1/command.go)

## 比较范围

对照 redix `65dc297`、原版 redigo `v1.9.3` 和 go-redis `v9.24.1`。比较从读取完整回复到取得所需 Go 类型这一段，假设命令输入、协议、返回内容和调用方需要的信息一致。三方共同对照使用 RESP2，RESP3 场景比较 redix 和 go-redis。本文的数据是根据源码和数据布局推导的开销，吞吐量、延迟和进程峰值内存需要单独测量。 [redigo v1.9.3](https://github.com/gomodule/redigo/tree/v1.9.3) · [go-redis v9.24.1](https://github.com/redis/go-redis/tree/v9.24.1)

## 从字节到结果

| 路径 | 读取阶段 | 转换阶段 |
|---|---|---|
| **redix** | 将完整回复收进连续的 RESP 字节缓冲。数组和 Map 的子元素仍由原始字节表示。 | 访问容器时建立 `uint32` 偏移索引。每个目标类型在进入转换循环前选好转换函数，逐项按 RESP 类型直接写入 `[]T`、元组或 Map。 [RESP 读取](resp2.go#L44) · [偏移索引](value.go#L37) · [泛型转换](result.go#L55) |
| **redigo** | 递归生成 `interface{}` 回复。整数读成 `int64`，bulk string 单独读成 `[]byte`，数组读成 `[]interface{}`。 | `Int64s`、`Strings`、`StringMap` 等先取出接口容器，再逐元素做类型分支或断言，生成目标容器。 [读取源码](https://github.com/gomodule/redigo/blob/v1.9.3/redis/conn.go#L628-L682) · [转换源码](https://github.com/gomodule/redigo/blob/v1.9.3/redis/reply.go#L249-L438) |
| **go-redis 通用命令** | `Do` 使用通用 reader。数组、Set 等生成 `[]interface{}`，RESP3 Map 生成 `map[interface{}]interface{}`。`MGet` 也返回 `[]interface{}` 来保留空项。 | 调用方需要具体元素类型时，再逐项转换。 [通用 reader](https://github.com/redis/go-redis/blob/v9.24.1/internal/proto/reader.go#L466-L496) · [数组和 Map](https://github.com/redis/go-redis/blob/v9.24.1/internal/proto/reader.go#L732-L787) · [MGet](https://github.com/redis/go-redis/blob/v9.24.1/string_commands.go#L389) |
| **go-redis 专用命令** | `IntCmd` 直接读取整数，`StringCmd` 读取字符串，`HGetAll` 直接填充 `map[string]string`。 | 所需类型和命令返回类型一致时，调用方可直接取值。 [整数解码](https://github.com/redis/go-redis/blob/v9.24.1/command.go#L1597) · [字符串解码](https://github.com/redis/go-redis/blob/v9.24.1/command.go#L2195) · [HGETALL 解码](https://github.com/redis/go-redis/blob/v9.24.1/command.go#L2781) |

redix 的 `getConvFunc[T]` 仍用一次类型 switch 和一次函数类型断言选择转换器。比如 `MGet[int64]()` 在循环前选择 `Value.ToInt64`，循环内对每个元素检查 RESP 类型和空值，再转换到 `int64`。因此减少的是**每个回复元素上的接口类型检查**，容器边界扫描、数值解析和结果写入仍然存在。读取容器时会识别 RESP 边界，建立索引时会再次扫描这些边界。RESP3 浮点值在读取时还会解析一次以校验格式，转为 `float64` 时再解析一次。 [转换器选择和数组转换](result.go#L55) · [RESP3 校验](resp3.go#L58) · [偏移索引](value.go#L47)

## 内存模型

以 64 位 Go 上的含 `N` 个元素的普通一维数组为例。下表只计算对应底层存储的逻辑大小，切片头、分配器取整、回复缓冲增长、接口载荷的独立分配以及命令对象开销均需另计。

| 存储项 | 理论大小 |
|---|---:|
| redigo 或 go-redis 通用解码的 `[]any` 接口槽 | `16 × N` 字节 |
| redix 的 `[]uint32` 元素偏移，包括结束位置 | `4 × (N + 1)` 字节 |
| redix 保留的 RESP 字节，包括类型前缀、长度和分隔符 | `B` 字节，`B` 为回复字节数 |
| redix `MGet[int64]()` 的最终数值及存在标记 | `8 × N + N` 字节 |

以 1,024 个元素为例，接口槽为 **16 KiB**，偏移索引约为 **4 KiB**。这约 12 KiB 是两种容器表示的差额。如果所有元素都是 RESP 整数 `:1000\r\n`，原始回复逻辑长度约 7 KiB。加上索引和约 9 KiB 的最终数值及存在标记，redix 在转换期间同时持有这三部分时，逻辑存储合计约 **20 KiB**。通用解码的 16 KiB 同样只包含接口槽，动态值和最终输出要另算。 [索引布局](value.go#L23) · [类型化结果与存在标记](result.go#L100)

接口槽只说明容器占用。把一个值放进 `any` 是否额外分配，取决于实际值的表示和 Go 编译器的逃逸分析。redix 的偏移数组没有逐元素指针，可减少 GC 扫描容器的工作，但每个最终字符串、调用方保留的 `Value` 和其他对象会继续影响存活内存。只留下一个很小的子 `Value` 也可能让整个回复缓冲保持存活。 [子元素视图](value.go#L97)

## 常见回复的取舍

- **单个整数，例如 `INCR`。** redix 延迟解析整数文本，取值时用短生命周期的字符串视图向 `strconv` 提供输入。redigo 先解析成 `int64` 并装进接口，之后取回这个整数。go-redis 的 `IntCmd` 直接填充 `int64`。这种情况下 redix 省去的装箱很有限，保留 RESP 字节仍有成本。 [redix 整数转换](value.go#L342) · [redigo 整数转换](https://github.com/gomodule/redigo/blob/v1.9.3/redis/reply.go#L67) · [go-redis 整数解码](https://github.com/redis/go-redis/blob/v9.24.1/internal/proto/reader.go#L808)
- **字符串和大值，例如 `GET`。** redix 的 `Get[string]()` 和 `Get[[]byte]()` 返回独立数据，普通 bulk string 需要从已保存的回复复制载荷。redigo 的 `Bytes` 可直接交付读取阶段分配的载荷切片。go-redis 普通构建下的 bulk string 读取可将自己拥有的载荷缓冲转换为字符串视图。缓冲区够大时，`GetToBuffer` 还能直接把载荷读进调用方的切片。这类负载应重点比较复制的字节数。 [redix 字符串和字节转换](value.go#L467) · [redigo Bytes](https://github.com/gomodule/redigo/blob/v1.9.3/redis/reply.go#L178) · [go-redis bulk string](https://github.com/redis/go-redis/blob/v9.24.1/internal/proto/reader.go#L528) · [go-redis 调用方缓冲](https://github.com/redis/go-redis/blob/v9.24.1/internal/proto/reader.go#L906)
- **批量读取，例如 `MGET`。** redix 由原始字节直接填充目标切片，用 `[]bool` 区分空项和零值。redigo 和 go-redis 的通用数组路径会先填充接口槽。批量小元素更容易体现省去中间对象的收益，最终都要保留大字符串时，载荷复制可能主导成本。比较时应保持输出类型与空值语义一致。 [redix MGet](result.go#L100) · [redigo 切片转换](https://github.com/gomodule/redigo/blob/v1.9.3/redis/reply.go#L249) · [go-redis SliceCmd](https://github.com/redis/go-redis/blob/v9.24.1/command.go#L1480)
- **Map 和嵌套回复，例如 `HGETALL` 或 Lua 返回的异构数组。** redix 按读取需要建立索引。原生 RESP3 Map 的键值对可以共享顶层偏移索引，真正的嵌套数组转成元组时仍会为各行建立索引。对比通用的动态结果树，redix 可减少嵌套容器和逐项断言。对比 go-redis 的 `HGetAll` 或 `ZRangeWithScores`，专用 reader 能直接生成 Map 或行结果，省去单独的索引遍历。`ZRangeWithScores` 的 `Z.Member` 仍是接口字段，分数直接存为 `float64`。 [redix Map 视图](value.go#L104) · [redix 元组数组](result.go#L207) · [go-redis HGETALL](https://github.com/redis/go-redis/blob/v9.24.1/command.go#L2781) · [go-redis ZSliceCmd](https://github.com/redis/go-redis/blob/v9.24.1/command.go#L4734) · [Z 类型](https://github.com/redis/go-redis/blob/v9.24.1/sortedset_commands.go#L786)

只想读取回复里少数元素时，redix 可以先取 `Value`，再从同一个 `ArrayView` 读取所需元素。这样能省去其他元素的类型转换，但首次建索引需要遍历容器。反复调用 `AsArray` 或泛型集合转换会重新建索引、生成结果。只需要原始协议字节时，go-redis 也提供 `DoRaw` 和 `DoRawWriteTo`。 [redix 数组视图](value.go#L37) · [go-redis 原始回复入口](https://github.com/redis/go-redis/blob/v9.24.1/commands.go#L492-L504)

## 如何验证

用固定 RESP 样本单独测量**读入回复**和**拿到最终 Go 结果**，记录 `ns/op`、`B/op`、`allocs/op`。先测单整数、不同大小的 `GET`、包含空项的 `MGET`、`HGETALL` 和嵌套元组。再用相同的 Docker Valkey、连接数和流水线深度测端到端结果，区分解析时间和网络及服务端耗时。需要比较长期持有结果的内存时，分别采集分配量和存活堆数据，记录保留 `Value` 与只保留最终结果的差异。
