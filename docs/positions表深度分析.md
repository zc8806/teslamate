# positions 表深度分析

> 覆盖范围：表设计 → 数据采集 → 插入时机 → 数据流转 → 前端展示 → 性能优化  
> 生成日期：2026-04-20

---

## 目录

1. [表定位与战略地位](#1-表定位与战略地位)
2. [完整字段设计](#2-完整字段设计)
3. [数据库索引设计](#3-数据库索引设计)
4. [Schema 演进历史](#4-schema-演进历史)
5. [数据来源：Tesla API](#5-数据来源tesla-api)
6. [数据采集机制 A：API 轮询](#6-数据采集机制-a--api-轮询)
7. [数据采集机制 B：WebSocket 流式](#7-数据采集机制-b--websocket-流式)
8. [精确的插入时机](#8-精确的插入时机)
9. [行程生命周期与 positions 的关系](#9-行程生命周期与-positions-的关系)
10. [海拔数据的异步补充](#10-海拔数据的异步补充)
11. [MQTT 发布集成](#11-mqtt-发布集成)
12. [前端 UI 展示](#12-前端-ui-展示)
13. [Grafana 仪表盘查询](#13-grafana-仪表盘查询)
14. [GPX 导出](#14-gpx-导出)
15. [地址修复服务](#15-地址修复服务)
16. [完整数据流图](#16-完整数据流图)
17. [核心 SQL 查询分析](#17-核心-sql-查询分析)
18. [数据量估算](#18-数据量估算)
19. [性能设计总结](#19-性能设计总结)

---

## 1. 表定位与战略地位

`positions` 是 TeslaMate 的**核心原始数据表**，承担以下三重角色：

| 角色 | 说明 |
|------|------|
| **原始数据仓库** | Tesla API 每次采集的完整车辆快照直接写入此表，不做聚合 |
| **行程计算基础** | `drives` 表的所有聚合指标（距离、时长、能耗、速度等）全部通过对 positions 的窗口函数查询计算得出 |
| **实时状态载体** | LiveView 仪表盘显示的当前车速、电量、位置均读取最新一条 position 记录 |

`positions` 与其他表的量级对比：

```
positions       ████████████████████████████████████  百万级（主要数据源）
charges         ████████                               十万级
states          ██                                     万级
drives          █                                      千级
charging_procs  █                                      千级
cars            ·                                      个位
```

---

## 2. 完整字段设计

**Schema 文件：** `lib/teslamate/log/position.ex`

### 2.1 主键与时间

| 字段 | 类型 | 约束 | 设计说明 |
|------|------|------|----------|
| `id` | integer | PK，自增 | 行级主键 |
| `date` | utc_datetime_usec | NOT NULL，INDEX | **Tesla 设备时间戳**（非数据库写入时间），精度微秒，用于时序查询 |
| `inserted_at` | utc_datetime_usec | NOT NULL | 数据库写入时间（Ecto 自动维护） |
| `updated_at` | utc_datetime_usec | NOT NULL | 记录更新时间（elevation 补充后更新） |

> **关键设计**：`date` 使用 Tesla 设备上报的时间戳，不是服务器写入时间。这确保了即使数据延迟到达，排序和分析仍按真实物理时间进行。

### 2.2 地理位置

| 字段 | 类型 | 约束 | 设计说明 |
|------|------|------|----------|
| `latitude` | numeric(8,6) | NOT NULL，read_after_write | 纬度，精度到小数点后 6 位（约 0.11 米精度） |
| `longitude` | numeric(9,6) | NOT NULL，read_after_write | 经度，精度到小数点后 6 位 |
| `elevation` | smallint | NULL | 海拔（米），**非 API 采集，由 Terrain 服务异步回填** |

> **read_after_write 标注**：latitude/longitude 使用 `read_after_writes: true` 修饰符，Ecto 在插入后会重新从数据库读取这两个字段的实际值。这是因为 PostgreSQL 的 numeric 类型存储精度与 Elixir 浮点数可能产生微小差异，回读保证了应用层拿到的是数据库真实存储值。

### 2.3 行驶动态数据

| 字段 | 类型 | 约束 | 单位 | 设计说明 |
|------|------|------|------|----------|
| `speed` | smallint | NULL | km/h | Tesla API 返回 mph，插入前转换为 km/h |
| `power` | smallint | NULL | kW | 负值表示能量回收（再生制动），正值表示放电驱动 |
| `odometer` | float | NULL | km | Tesla API 返回英里，插入前转换 |

### 2.4 电池状态

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `battery_level` | smallint | NULL | 电量百分比 0–100%（含保留电量） |
| `usable_battery_level` | smallint | NULL | 可用电量百分比（低温时低于 battery_level） |
| `ideal_battery_range_km` | numeric(6,2) | NULL | Tesla 理想续航估算，天气/使用加权 |
| `est_battery_range_km` | numeric(6,2) | NULL | Tesla 基于近期驾驶习惯的估算续航 |
| `rated_battery_range_km` | numeric(6,2) | NULL | EPA 标准测试续航，固定值 |
| `battery_heater` | boolean | NULL | 是否安装电池加热系统（硬件能力） |
| `battery_heater_on` | boolean | NULL | 电池加热器当前是否运行 |
| `battery_heater_no_power` | boolean | NULL | 电池加热器是否因功率不足无法运行 |

> **三种续航的差异**：`ideal` 是理想状态估算（Tesla 内部算法），`est` 是根据最近几百公里驾驶数据动态计算的，`rated` 是 EPA 标准值（恒定）。三者在 Grafana 的电池退化分析中分别用于不同维度的分析。

### 2.5 气候与温度

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `outside_temp` | numeric(4,1) | NULL | 车外环境温度（精度 0.1°） |
| `inside_temp` | numeric(4,1) | NULL | 车内温度 |
| `driver_temp_setting` | numeric(4,1) | NULL | 驾驶员侧目标温度设定 |
| `passenger_temp_setting` | numeric(4,1) | NULL | 乘客侧目标温度设定 |
| `fan_status` | integer | NULL | 风扇档位（0 = 关闭） |
| `is_climate_on` | boolean | NULL | 空调系统是否开启 |
| `is_rear_defroster_on` | boolean | NULL | 后除雾是否开启 |
| `is_front_defroster_on` | boolean | NULL | 前除雾是否开启 |

### 2.6 胎压监测（TPMS）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `tpms_pressure_fl` | numeric(4,1) | NULL | 左前轮胎压（bar 或 psi） |
| `tpms_pressure_fr` | numeric(4,1) | NULL | 右前轮胎压 |
| `tpms_pressure_rl` | numeric(4,1) | NULL | 左后轮胎压 |
| `tpms_pressure_rr` | numeric(4,1) | NULL | 右后轮胎压 |

### 2.7 外键关联

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `car_id` | smallint | FK → cars，NOT NULL，INDEX，on_delete: delete_all | 所属车辆（删车时级联删除所有位置） |
| `drive_id` | integer | FK → drives，NULL，INDEX，on_delete: nilify_all | 所属行程（行程删除时置 NULL，位置保留） |

> **drive_id 的设计哲学**：`on_delete: :nilify_all` 意味着删除行程记录时，关联的 positions 不会被删除，只是 `drive_id` 被清空。这保证了原始数据的完整性，行程可以从 positions 重新计算重建。

---

## 3. 数据库索引设计

### 3.1 索引完整列表

```sql
-- 1. 地理空间索引（创建于 20191003130650）
CREATE INDEX positions_geofences_index
ON positions USING GIST (ll_to_earth(latitude, longitude));

-- 2. 时间序列 BRIN 索引（创建于 20260411070212）
CREATE INDEX positions_date_brin_idx
ON positions USING BRIN (date timestamp_minmax_multi_ops)
WITH (autosummarize = true, pages_per_range = 64);

-- 3. 行程+时间复合 BRIN 索引（创建于 20260411070212）
CREATE INDEX positions_drive_id_date_brin_idx
ON positions USING BRIN (drive_id, date timestamp_minmax_multi_ops)
WITH (autosummarize = true, pages_per_range = 64);

-- 4. 偏过滤索引：非流式行程位置（创建于 20240915193446）
CREATE INDEX positions_drive_battery_range_idx
ON positions (car_id, date)
WHERE ideal_battery_range_km IS NOT NULL;
```

### 3.2 索引设计深度解析

**为什么用 BRIN 而不是 BTREE（时间字段）？**

positions 表的 `date` 字段是典型的**顺序追加型时间序列**——新数据永远比旧数据大，物理存储顺序与逻辑顺序高度一致。BRIN（Block Range Index）针对这类场景专门设计：

| 特性 | BTREE | BRIN |
|------|-------|------|
| 存储空间 | 大（每行一个索引项） | 极小（每 64 页一个范围摘要） |
| 写入开销 | 高（每次插入更新索引） | 极低（仅更新范围摘要） |
| 适用场景 | 随机写入、频繁更新 | 顺序追加、时间序列 |
| 范围查询效率 | 优秀 | 良好（pages_per_range 调优） |

`pages_per_range=64` 意味着每 64 个数据页（约 512KB）只需存储一条 BRIN 摘要记录，对于 1000 万行的 positions 表，BRIN 索引大小可能只有 BTREE 的 1/100。

**`autosummarize=true`** 允许 PostgreSQL 在后台自动维护索引摘要，无需等待 VACUUM 触发。

**地理空间索引的作用：**

`ll_to_earth(latitude, longitude)` 将经纬度转换为三维地球坐标系中的一个点（point on earth），配合 `earth_distance()` 函数可以高效计算两点间距离。地理围栏匹配时的核心查询正是利用这个索引：

```sql
-- 地理围栏检测的底层查询逻辑
SELECT g.* FROM geofences g
WHERE earth_distance(
  ll_to_earth(g.latitude, g.longitude),
  ll_to_earth($lat, $lng)
) <= g.radius
```

---

## 4. Schema 演进历史

| 迁移版本 | 时间 | 变更内容 |
|----------|------|----------|
| 20190330170000 | 2019-03 | 初始建表：位置、速度、功率、电量、气候、除雾字段 |
| 20191003130650 | 2019-10 | 新增地理空间 GIST 索引（`ll_to_earth`） |
| 20200203120311 | 2020-02 | 变更级联行为：drives 删除时 drive_id 置 NULL（原为级联删除） |
| 20200410112005 | 2020-04 | 精度调整：lat/lng 改为 numeric(8,6)/(9,6)，温度 numeric(4,1)，续航 numeric(6,2) |
| 20200502101422 | 2020-05 | 新增胎压字段：tpms_pressure_fl/fr/rl/rr |
| 20240915193446 | 2024-09 | 新增偏过滤索引：`(car_id, date) WHERE ideal_battery_range_km IS NOT NULL` |
| 20260411070212 | 2026-04 | 用 BRIN 替换 BTREE 时间索引，优化大数据量性能 |

> **关键决策：2020-02 的级联行为变更**  
> 最初 positions 随 drive 的删除而级联删除，这意味着删除一次误记录的行程会导致原始位置数据永久丢失。改为 `nilify_all` 后，原始数据得以保留，支持了后续的行程重新计算（repair）功能。

---

## 5. 数据来源：Tesla API

Tesla 提供两条数据通道，TeslaMate 同时使用：

### 5.1 REST API 端点

```
GET /api/1/vehicles/{vehicle_id}/vehicle_data
    ?endpoints=charge_state;climate_state;drive_state;
               vehicle_state;vehicle_config;location_data
```

返回的 JSON 结构（与 positions 字段的映射）：

```
vehicle_data
├── drive_state
│   ├── timestamp          → positions.date (ms → DateTime)
│   ├── latitude           → positions.latitude
│   ├── longitude          → positions.longitude
│   ├── speed              → positions.speed (mph → km/h)
│   └── power              → positions.power
├── charge_state
│   ├── battery_level      → positions.battery_level
│   ├── usable_battery_level → positions.usable_battery_level
│   ├── ideal_battery_range  → positions.ideal_battery_range_km (mi → km)
│   ├── est_battery_range    → positions.est_battery_range_km (mi → km)
│   ├── battery_range        → positions.rated_battery_range_km (mi → km)
│   ├── battery_heater       → positions.battery_heater
│   ├── battery_heater_on    → positions.battery_heater_on
│   └── battery_heater_no_power → positions.battery_heater_no_power
├── climate_state
│   ├── outside_temp       → positions.outside_temp
│   ├── inside_temp        → positions.inside_temp
│   ├── driver_temp_setting → positions.driver_temp_setting
│   ├── passenger_temp_setting → positions.passenger_temp_setting
│   ├── fan_status         → positions.fan_status
│   ├── is_climate_on      → positions.is_climate_on
│   ├── is_rear_defroster_on → positions.is_rear_defroster_on
│   └── is_front_defroster_on → positions.is_front_defroster_on
└── vehicle_state
    ├── tpms_pressure_fl   → positions.tpms_pressure_fl
    ├── tpms_pressure_fr   → positions.tpms_pressure_fr
    ├── tpms_pressure_rl   → positions.tpms_pressure_rl
    └── tpms_pressure_rr   → positions.tpms_pressure_rr
```

**单位转换逻辑（发生在插入前）：**
- 速度：`mph × 1.609344 → km/h`
- 里程：`miles × 1.609344 → km`
- 续航：`miles × 1.609344 → km`
- 温度：不转换，原始摄氏度存储（设置页展示时根据用户设置换算 ℉）

### 5.2 WebSocket 流式 API

```
wss://streaming.vn.teslamotors.com/streaming/
（中国区：wss://streaming.vn.cloud.tesla.cn/streaming/）
```

流式数据的列结构（逗号分隔字符串）：
```
speed, odometer, soc, elevation, est_heading, est_lat, est_lng,
power, shift_state, range, est_range, heading
```

与 REST API 相比，流式 API 的 positions 字段**更少但更实时**：

| 流式字段 | 对应 position 字段 | REST API 对应 |
|----------|-------------------|---------------|
| `est_lat` | latitude | drive_state.latitude |
| `est_lng` | longitude | drive_state.longitude |
| `elevation` | elevation（直接获得，无需 SRTM） | 无 |
| `speed` | speed | drive_state.speed |
| `power` | power | drive_state.power |
| `soc` | battery_level | charge_state.battery_level |
| `odometer` | odometer | drive_state.odometer |
| `range` | rated_battery_range_km | charge_state.battery_range |
| `est_range` | est_battery_range_km | charge_state.est_battery_range |

> **流式 API 的限制**：缺少 `ideal_battery_range_km`、气候数据、胎压数据。这些字段在流式模式下的 position 记录中为 NULL。这也是偏过滤索引 `WHERE ideal_battery_range_km IS NOT NULL` 的设计原因——用于区分 REST 采集的位置点（含电池续航）和流式采集的位置点。

---

## 6. 数据采集机制 A：API 轮询

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`

Vehicle 模块是一个 `GenStateMachine`（有限状态机），不同车辆状态对应不同的轮询频率和插入策略。

### 6.1 状态机状态图

```
          ┌──────────────────────────────────────────┐
          │           车辆状态机                      │
          │                                          │
  启动 ──→ :start                                    │
          │                                          │
          ↓                                          │
    :online ←──────────────────────────────────────┐│
          │                                         ││
    [空闲5分钟超时] ──→ 插入 position               ││
          │                                         ││
          ↓                                         ││
    :suspended ──→ 插入 position ──→ 等待唤醒       ││
          │                                         ││
          ↓ (shift_state = D/N/R)                   ││
    :driving ──────────────────────────────────────→┘│
          │                                          │
    [每 2.5s 轮询] ──→ 插入 position（drive_id 关联）│
          │                                          │
          ↓ (shift_state = P / nil)                  │
    行程结束 ──→ close_drive()                       │
          │                                          │
          ↓ (plugged_in)                             │
    :charging ─────────────────────────────────────→┘
          │
    [每 5s 轮询] ──→ 插入 position（作为充电位置）
          │
          ↓ (unplugged)
    充电结束 ──→ close_charging_process()
```

### 6.2 各状态下的插入触发条件

**状态：`:online`（在线但未行驶）**
```elixir
# 触发条件：:position_stored 超时（默认 5 分钟）
def handle_event(:state_timeout, :position_stored, :online, data) do
  with {:ok, car} <- fetch_vehicle_data(data),
       {:ok, position} <- insert_position(car, position_attrs) do
    {:keep_state, data, schedule_position_storing(data)}
  end
end
```
- 频率：每 **5 分钟** 一条
- drive_id：NULL（不在行程中）

**状态：`:driving`（行驶中）**
```elixir
# API 轮询触发（每 2.5 秒）
def handle_event(:state_timeout, :fetch, :driving, data) do
  with {:ok, car_data} <- fetch_vehicle_data(data),
       {:ok, position} <- insert_position(data.drive, position_attrs) do
    # drive_id 自动关联到当前行程
    {:keep_state, data, [{:state_timeout, 2500, :fetch}]}
  end
end
```
- 频率：每 **2.5 秒** 一条
- drive_id：关联当前行程 ID

**状态：`:charging`（充电中）**
```elixir
# 充电时的位置插入（充电开始时）
def handle_event(:enter, :online, :charging, data) do
  {:ok, position} = insert_position(data.car, position_attrs)
  {:ok, charging_process} = start_charging_process(position)
  # ...
end
```
- 频率：每 **5 秒** 一条（随充电数据一起）
- drive_id：NULL

**状态：`:suspended`（准备休眠）**
```elixir
# 进入休眠前插入最后一条位置
def handle_event(:enter, :online, :suspended, data) do
  {:ok, position} = insert_position(data.car, position_attrs)
  {:keep_state, %{data | last_position: position}}
end
```
- 触发时机：**单次**，进入休眠状态时

---

## 7. 数据采集机制 B：WebSocket 流式

**代码位置：** `lib/tesla_api/stream.ex`

当 `car_settings.use_streaming_api = true` 时，Tesla WebSocket 流同时运行。

### 7.1 流式数据处理路径

```elixir
# Vehicle 状态机接收流式数据
def handle_info({:stream, %Stream.Data{} = data}, state, vehicle_data) do
  position_attrs = %{
    date:      data.time,
    latitude:  data.est_lat,
    longitude: data.est_lng,
    speed:     data.speed,        # mph，插入前转换
    power:     data.power,
    odometer:  data.odometer,     # miles，插入前转换
    battery_level: data.soc,
    elevation: data.elevation,    # 直接来自 Tesla，不需要 SRTM
    rated_battery_range_km: data.range,
    est_battery_range_km:   data.est_range,
    # 气候、胎压等字段：从最近一次 REST API 响应中合并
  }
  insert_position(current_drive_or_car, position_attrs)
end
```

### 7.2 流式 vs 轮询对比

| 维度 | REST API 轮询 | WebSocket 流式 |
|------|--------------|----------------|
| 触发方式 | 定时器主动拉取 | Tesla 服务器主动推送 |
| 行驶中频率 | 每 2.5 秒 | 实时（状态变化即推送） |
| 字段完整性 | 全部 30+ 字段 | 仅核心 12 字段 |
| `elevation` | NULL（事后 SRTM 补充） | 直接可用 |
| `ideal_battery_range_km` | ✅ 有 | ❌ 无 |
| 气候数据 | ✅ 有 | ❌ 无 |
| 胎压数据 | ✅ 有 | ❌ 无 |
| 充电中 | ✅ 支持 | ❌ 不适用 |
| 网络依赖 | 周期性请求 | 持续长连接 |

---

## 8. 精确的插入时机

下表完整列举所有触发 `Log.insert_position/2` 的场景：

| 触发场景 | 车辆状态 | drive_id | 频率 | 备注 |
|----------|----------|----------|------|------|
| 行驶中 API 轮询 | `:driving` | 当前行程 ID | 每 2.5 秒 | 最高频率插入点 |
| 行驶中流式接收 | `:driving` | 当前行程 ID | 实时 | 与轮询并行，可能有重叠 |
| 充电中轮询 | `:charging` | NULL | 每 5 秒 | 充电过程位置点 |
| 在线空闲超时 | `:online` | NULL | 每 5 分钟 | 防止长时间无数据 |
| 进入休眠前 | `:online→suspended` | NULL | 单次 | 记录最后已知位置 |
| 行程开始时 | `:online→driving` | 新行程 ID | 单次 | 行程首个位置点 |
| 行程结束时 | `:driving→online` | 当前行程 ID | 单次 | 行程最后位置点 |
| 充电开始时 | `:online→charging` | NULL | 单次 | 确定充电位置 |
| 充电结束时 | `:charging→online` | NULL | 单次 | 充电结束位置 |
| 固件更新完成 | 任意 | NULL | 单次 | 记录更新时位置 |
| 离线行程超时 | `:driving→offline` | 当前行程 ID | 单次 | 数据中断时强制关闭行程 |

---

## 9. 行程生命周期与 positions 的关系

### 9.1 行程开始

```
检测到 shift_state = "D" / "N" / "R"
        ↓
Log.start_drive(car_id)
  → INSERT INTO drives (start_date, car_id, ...) → 获得 drive.id
        ↓
insert_position(%Drive{id: drive.id}, attrs)
  → INSERT INTO positions (car_id, drive_id, ...) — drive_id 首次关联
```

### 9.2 行程中持续写入

```
每 2.5 秒（或流式推送）
        ↓
insert_position(%Drive{id: drive.id}, attrs)
  → INSERT INTO positions (car_id=X, drive_id=Y, date=T, lat, lng, speed, ...)
```

### 9.3 行程结束与聚合计算

```
检测到 shift_state = "P" / nil
        ↓
Log.close_drive(drive.id)
        ↓
[窗口函数查询 positions WHERE drive_id = ?]

SELECT
  count(*) as count,
  first_value(date) OVER w AS start_date,
  last_value(date)  OVER w AS end_date,
  first_value(id)   OVER w AS start_position_id,
  last_value(id)    OVER w AS end_position_id,
  first_value(odometer) OVER w AS start_km,
  last_value(odometer)  OVER w AS end_km,
  avg(outside_temp) AS outside_temp_avg,
  avg(inside_temp)  AS inside_temp_avg,
  max(speed)        AS speed_max,
  max(power)        AS power_max,
  min(power)        AS power_min,
  -- 利用 LAG 函数计算逐点高度差累加得出爬升/下降
  sum(CASE WHEN elev_diff > 0 THEN elev_diff END) AS ascent,
  sum(CASE WHEN elev_diff < 0 THEN ABS(elev_diff) END) AS descent
FROM (
  SELECT *, elevation - LAG(elevation) OVER (ORDER BY date) AS elev_diff
  FROM positions
  WHERE drive_id = ?
  AND ideal_battery_range_km IS NOT NULL  -- 过滤流式位置点
) sub

        ↓
验证：count >= 2 AND distance >= 0.01 km
        ↓
通过 → UPDATE drives SET distance, duration_min, speed_max, ...
       → 反向地理编码 start_position / end_position → 写入 addresses
       → 地理围栏匹配 → 写入 start_geofence_id / end_geofence_id
        ↓
不通过（短暂移动/误触）→ DELETE FROM drives WHERE id = ?
                         positions.drive_id → NULL（nilify）
```

> **关键发现**：`close_drive` 中的窗口函数加了过滤条件 `ideal_battery_range_km IS NOT NULL`，这意味着**流式 API 采集的纯位置点不参与行程的聚合计算**（因为流式数据没有 ideal 续航字段）。爬升/下降计算依赖海拔字段，而流式数据有海拔，REST 轮询数据没有——因此实际计算时使用哪类数据取决于两种采集方式的数据分布。

---

## 10. 海拔数据的异步补充

**代码位置：** `lib/teslamate/terrain.ex`

### 10.1 工作流程

```
启动后每 6 小时执行一次
        ↓
查询待补充海拔的位置点：
  SELECT id, latitude, longitude
  FROM positions
  WHERE elevation IS NULL
    AND ideal_battery_range_km IS NOT NULL  -- 仅 REST 采集的点
    AND id > :last_processed_id
    AND date > NOW() - INTERVAL '10 days'   -- 只处理近期数据
  ORDER BY id ASC
  LIMIT 100

        ↓
批量调用 SRTM 库（Shuttle Radar Topography Mission）
  SRTM 数据来自 NASA 2000 年航天飞机雷达地形测量任务
  精度：约 30 米（1 弧秒）
  缓存目录：由 SRTM_CACHE 环境变量配置

        ↓
UPDATE positions SET elevation = :value WHERE id = :id
（每条单独更新，触发 updated_at 变更）
```

### 10.2 设计含义

- 海拔不是实时数据，而是**离线地理数据库补充**
- 流式 API 采集的 positions 已有 Tesla 提供的 elevation，不需要 SRTM 补充
- 近 10 天的数据优先处理（支持实时 Grafana 显示）
- 批次上限 100 条防止内存和 I/O 压力

---

## 11. MQTT 发布集成

**代码位置：** `lib/teslamate/mqtt/`

positions 数据通过以下路径发布到 MQTT：

```
insert_position() 成功后
        ↓
Vehicle 状态机广播 VehicleSummary（Phoenix PubSub）
  包含最新 position 的关键字段：
  - latitude, longitude, elevation
  - speed, power
  - battery_level, usable_battery_level
  - est_battery_range_km, rated_battery_range_km
  - outside_temp, inside_temp
  - is_climate_on

        ↓
Mqtt.PubSub.VehicleSubscriber 接收广播
        ↓
逐字段发布到 MQTT Topics：

teslamate/cars/{car_id}/latitude          → "37.7749"
teslamate/cars/{car_id}/longitude         → "-122.4194"
teslamate/cars/{car_id}/elevation         → "42"
teslamate/cars/{car_id}/speed             → "65"
teslamate/cars/{car_id}/power             → "45"
teslamate/cars/{car_id}/battery_level     → "78"
teslamate/cars/{car_id}/outside_temp      → "18.5"
teslamate/cars/{car_id}/est_battery_range_km → "280.3"
... (每个字段一个 Topic)
```

**MQTT_NAMESPACE 环境变量**可在 Topic 前添加命名空间前缀，如 `home/teslamate/cars/1/latitude`。

下游消费者（Home Assistant、Node-RED 等）可订阅这些 Topics 实现自动化：
- 到家自动开灯（订阅 latitude/longitude）
- 低电量通知（订阅 battery_level）
- 远程启动空调（读取 outside_temp）

---

## 12. 前端 UI 展示

### 12.1 实时仪表盘（CarLive.Summary）

**代码位置：** `lib/teslamate_web/live/car_live/summary.ex`

仪表盘通过 Phoenix LiveView 实现实时更新，无需刷新页面：

```
positions 表写入新记录
    ↓
Vehicle 状态机广播 VehicleSummary（PubSub）
    ↓
CarLive.Summary 进程接收广播（handle_info）
    ↓
更新组件内部 socket.assigns 状态
    ↓
LiveView diff 算法计算最小 DOM 变更
    ↓
通过 WebSocket 推送到浏览器（仅变更部分）
    ↓
浏览器局部更新 UI（无页面刷新）
```

**仪表盘上来自 positions 的字段展示：**

| UI 显示内容 | 数据来源 |
|------------|----------|
| 当前车速（如 "65 km/h"） | `positions.speed` |
| 实时功率（如 "+45 kW"） | `positions.power` |
| 电池电量（如 "78%"） | `positions.battery_level` |
| 预计续航（如 "280 km"） | `positions.est_battery_range_km` 或 `rated_battery_range_km` |
| 车外温度（如 "18.5°C"） | `positions.outside_temp` |
| 海拔（如 "42 m"） | `positions.elevation` |
| 地图位置标记 | `positions.latitude` + `positions.longitude` |
| 空调状态图标 | `positions.is_climate_on` |

### 12.2 更新频率感知

用户在浏览器中看到的数据刷新频率，直接取决于 positions 写入频率：
- **行驶中**：每 2.5 秒刷新一次（流畅的实时感）
- **充电中**：每 5 秒刷新一次
- **静止在线**：每 5 分钟刷新一次
- **休眠/离线**：不刷新（显示最后一次已知状态）

---

## 13. Grafana 仪表盘查询

positions 表是多个 Grafana 仪表盘的数据来源：

### 13.1 行程地图面板

```sql
SELECT
  date,
  latitude,
  longitude,
  speed,
  power
FROM positions
WHERE drive_id = $drive_id
ORDER BY date ASC
```

用于在地图上绘制行程轨迹，颜色按速度或功率着色。

### 13.2 行程统计面板

```sql
SELECT
  max(speed)        AS "最高速度",
  avg(outside_temp) AS "平均温度",
  max(power)        AS "最大功率",
  min(power)        AS "最大回收"
FROM positions
WHERE drive_id = $drive_id
  AND ideal_battery_range_km IS NOT NULL
```

### 13.3 电池退化分析

```sql
SELECT
  date,
  rated_battery_range_km,
  battery_level
FROM positions
WHERE car_id = $car_id
  AND battery_level = 100
  AND rated_battery_range_km IS NOT NULL
ORDER BY date ASC
```

选取满电时的 `rated_battery_range_km`，绘制时序曲线，观察电池退化趋势。

### 13.4 温度与能耗关联分析

```sql
SELECT
  outside_temp,
  avg(power) AS avg_power
FROM positions
WHERE car_id = $car_id
  AND drive_id IS NOT NULL
GROUP BY ROUND(outside_temp)
ORDER BY outside_temp
```

---

## 14. GPX 导出

**代码位置：** `lib/teslamate_web/controllers/drive_controller.ex`  
**路由：** `GET /drive/:id/gpx`

```elixir
def gpx(conn, %{"id" => id}) do
  drive = Repo.get!(Drive, id)
  positions = 
    from(p in Position,
      where: p.drive_id == ^drive.id,
      order_by: [asc: p.date]
    ) |> Repo.all()
  
  render(conn, "show.gpx", drive: drive, positions: positions)
end
```

GPX 文件结构（每条 position 变成一个轨迹点）：
```xml
<trkpt lat="37.7749" lon="-122.4194">
  <ele>42</ele>                          <!-- positions.elevation -->
  <time>2024-01-15T08:30:00Z</time>      <!-- positions.date -->
  <extensions>
    <speed>65</speed>                    <!-- positions.speed -->
    <power>45</power>                    <!-- positions.power -->
  </extensions>
</trkpt>
```

---

## 15. 地址修复服务

**代码位置：** `lib/teslamate/repair.ex`

每小时运行一次，处理行程/充电会话中地址解析失败的情况：

```
查询 drives WHERE start_address_id IS NULL OR end_address_id IS NULL
        ↓
通过 start_position_id / end_position_id 找到对应的 positions 记录
        ↓
读取 positions.latitude + positions.longitude
        ↓
调用 OpenStreetMap Nominatim API 反向地理编码
        ↓
写入 addresses 表，更新 drives.start_address_id / end_address_id
```

此服务确保了网络故障或 API 限速导致的地址解析失败可以事后自动补全，positions 中的原始坐标是修复的基础。

---

## 16. 完整数据流图

```
┌─────────────────────────────────────────────────────────────────┐
│                         Tesla Cloud API                         │
│  REST: /vehicle_data (全量)    WSS: streaming (12字段实时流)    │
└──────────────────┬──────────────────────┬───────────────────────┘
                   │                      │
                   ▼                      ▼
        ┌──────────────────────────────────────────┐
        │      Vehicle GenStateMachine             │
        │  lib/teslamate/vehicles/vehicle.ex       │
        │                                          │
        │  状态: online/driving/charging/suspended │
        │  轮询间隔: 2.5s(驾驶) / 5s(充电) / 5min(空闲) │
        └──────────────────┬───────────────────────┘
                           │
                           ▼ Log.insert_position/2
        ┌──────────────────────────────────────────┐
        │          PostgreSQL: positions           │
        │  ~660,000 行/年/车（单车估算）           │
        └──┬────────┬──────────┬──────────┬────────┘
           │        │          │          │
           ▼        ▼          ▼          ▼
     行程结束   Terrain     Repair    PubSub 广播
   close_drive  海拔补充  地址修复  VehicleSummary
       │        (6h批次)  (每小时)      │
       ▼                               │
   drives 表聚合                       ├──→ MQTT Publisher
   (窗口函数计算)                      │    teslamate/cars/1/...
       │                               │
       ▼                               ├──→ CarLive.Summary
   addresses 表                        │    (浏览器实时刷新)
   geofences 匹配                      │
                                       └──→ Grafana
                                            (SQL 直查)
                                            ↑
                               DriveController (GPX 导出)
                               直接查询 positions WHERE drive_id=?
```

---

## 17. 核心 SQL 查询分析

### 17.1 插入操作（最高频）

```sql
INSERT INTO positions 
  (car_id, drive_id, date, latitude, longitude, speed, power, odometer,
   battery_level, usable_battery_level, ideal_battery_range_km, 
   est_battery_range_km, rated_battery_range_km,
   outside_temp, inside_temp, is_climate_on, fan_status,
   driver_temp_setting, passenger_temp_setting,
   is_rear_defroster_on, is_front_defroster_on,
   battery_heater, battery_heater_on, battery_heater_no_power,
   tpms_pressure_fl, tpms_pressure_fr, tpms_pressure_rl, tpms_pressure_rr,
   inserted_at, updated_at)
VALUES ($1, $2, $3, ...)
RETURNING latitude, longitude  -- read_after_writes 触发回读
```

### 17.2 行程关闭（最复杂）

```sql
SELECT
  count(*),
  min(p.id),  -- start_position_id
  max(p.id),  -- end_position_id
  avg(p.outside_temp),
  avg(p.inside_temp),
  max(p.speed),
  max(p.power),
  min(p.power),
  min(p.date),   -- start_date
  max(p.date),   -- end_date
  min(p.odometer), -- start_km
  max(p.odometer), -- end_km
  SUM(GREATEST(elev_diff, 0)) AS ascent,
  SUM(GREATEST(-elev_diff, 0)) AS descent
FROM (
  SELECT *,
    elevation - LAG(elevation) OVER (ORDER BY date) AS elev_diff
  FROM positions
  WHERE drive_id = $1
    AND ideal_battery_range_km IS NOT NULL
) p
```

### 17.3 海拔查询（定期批处理）

```sql
SELECT id, latitude, longitude
FROM positions
WHERE elevation IS NULL
  AND ideal_battery_range_km IS NOT NULL
  AND id > $last_id
  AND date > NOW() - INTERVAL '10 days'
ORDER BY id ASC
LIMIT 100
```

### 17.4 最新位置（实时仪表盘加载时）

```sql
SELECT * FROM positions
WHERE car_id = $1
ORDER BY date DESC
LIMIT 1
```

---

## 18. 数据量估算

### 18.1 单车年度估算

| 使用场景 | 频率 | 每天插入 | 年度总量 |
|----------|------|----------|----------|
| 行驶（每天 1 小时，每 2.5 秒） | 1,440 次/天 | 1,440 | 525,600 |
| 充电（每天 30 分钟，每 5 秒） | 360 次/天 | 360 | 131,400 |
| 在线空闲（每天 30 分钟，每 5 分钟） | 6 次/天 | 6 | 2,190 |
| **合计** | | **1,806** | **659,190** |

### 18.2 存储空间估算

每条 position 记录约 **200–250 字节**（含索引）。

| 规模 | 年度行数 | 年度存储 | 5 年存储 |
|------|----------|----------|----------|
| 单车轻度使用 | ~40 万 | ~80 MB | ~400 MB |
| 单车正常使用 | ~66 万 | ~132 MB | ~660 MB |
| 单车重度使用（网约车/Tesla Daily driver） | ~200 万 | ~400 MB | ~2 GB |
| 10 辆车 | ~660 万 | ~1.3 GB | ~6.6 GB |

### 18.3 关键阈值

- **500 万行**：BRIN 索引效果开始显著优于 BTREE
- **1000 万行**：建议检查 PostgreSQL `work_mem` 配置（推荐 256MB+）
- **5000 万行**：考虑按年份分区（PostgreSQL 声明式分区）

---

## 19. 性能设计总结

| 设计决策 | 原因 |
|----------|------|
| `date` 字段使用 Tesla 时间戳而非 `inserted_at` | 保证时序准确性，避免网络延迟影响分析结果 |
| BRIN 索引替代 BTREE（时间字段） | 顺序追加场景下存储开销降低 100 倍，写入性能提升 |
| `read_after_write` on lat/lng | 保证应用层拿到 PostgreSQL numeric 精确存储值 |
| `drive_id` 用 nilify_all 而非 cascade | 原始数据不随行程删除，支持重建 |
| `ideal_battery_range_km IS NOT NULL` 偏过滤 | 快速区分 REST 采集和流式采集的数据，不扫描全表 |
| 海拔数据异步补充而非实时查询 | SRTM 查询为本地 I/O 操作，异步处理不阻塞数据采集主路径 |
| 窗口函数计算行程指标 | 一次扫描完成所有聚合，避免多次 COUNT/AVG 查询 |
| 地理空间 GIST 索引 | 亚秒级地理围栏检测，支持任意半径的圆形匹配 |

---

*本文档由 Claude Code 深度分析源码生成，覆盖 positions 表从设计到前端展示的完整技术链路。*  
*参考文件：`lib/teslamate/log/position.ex`、`lib/teslamate/vehicles/vehicle.ex`、`lib/teslamate/log.ex`、`lib/teslamate/terrain.ex`、`lib/teslamate/repair.ex`、`lib/teslamate_web/controllers/drive_controller.ex`、`priv/repo/migrations/`*
