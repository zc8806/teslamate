# drives 表深度分析

> 覆盖范围：表设计 → 行程生命周期 → 数据采集 → 聚合计算 → 效率公式 → 离线处理 → GPX 导出 → MQTT → 前端展示 → Grafana  
> 生成日期：2026-04-20

---

## 目录

1. [表定位与战略地位](#1-表定位与战略地位)
2. [完整字段设计](#2-完整字段设计)
3. [数据库索引与约束](#3-数据库索引与约束)
4. [Schema 演进历史](#4-schema-演进历史)
5. [行程生命周期总览](#5-行程生命周期总览)
6. [阶段一：行程开始（start_drive）](#6-阶段一行程开始start_drive)
7. [阶段二：行程进行中（position 持续写入）](#7-阶段二行程进行中position-持续写入)
8. [阶段三：行程关闭（close_drive 聚合计算）](#8-阶段三行程关闭close_drive-聚合计算)
9. [行程有效性验证](#9-行程有效性验证)
10. [爬升/下降的计算算法](#10-爬升下降的计算算法)
11. [能耗效率计算公式](#11-能耗效率计算公式)
12. [车辆效率因子的自动标定](#12-车辆效率因子的自动标定)
13. [离线行驶处理机制](#13-离线行驶处理机制)
14. [行程超时强制关闭](#14-行程超时强制关闭)
15. [Streaming API 与轮询模式的差异](#15-streaming-api-与轮询模式的差异)
16. [Log 模块行程函数详解](#16-log-模块行程函数详解)
17. [GPX 导出](#17-gpx-导出)
18. [MQTT 发布集成](#18-mqtt-发布集成)
19. [前端 UI 展示](#19-前端-ui-展示)
20. [Grafana 仪表盘查询](#20-grafana-仪表盘查询)
21. [历史数据导入（Import 模块）](#21-历史数据导入import-模块)
22. [完整数据流图](#22-完整数据流图)
23. [核心 SQL 查询分析](#23-核心-sql-查询分析)
24. [数据量估算](#24-数据量估算)
25. [设计总结](#25-设计总结)

---

## 1. 表定位与战略地位

`drives` 表是 TeslaMate 中**数据价值最高**的表。它是原始 `positions` 数据经过聚合、计算后的**行程摘要**，也是用户日常分析的核心数据来源。

### 1.1 drives 与 positions 的关系

```
positions（原始采样）       drives（聚合摘要）
─────────────────────────────────────────────────
每行程 360~2400 条记录  →   每次行程 1 条记录
所有字段来自 Tesla API  →   大多数字段由窗口函数计算
约 60 字节/行            →   约 200 字节/行（含外键）
查询复杂（需 GROUP BY）  →   直接读取，Grafana 友好
```

### 1.2 drives 表的核心价值

| 维度 | 价值 |
|------|------|
| **历史分析** | "上个月跑了多少公里"、"能耗效率趋势"等统计 |
| **行程详情** | 起终点、时长、最高速度、温度等 |
| **地图轨迹** | 通过 positions 关联绘制 GPS 轨迹 |
| **成本核算** | 结合电量消耗和充电费用分析用车成本 |
| **GPX 导出** | 供第三方软件（佳明、Strava 等）使用 |
| **效率对比** | 不同路线、不同天气的能耗对比 |

### 1.3 量级对比

```
positions        百万级/年  （每行程 360~2400 条）
drives           千级/年    （每行程 1 条，约 250~365 行程/年）
```

`drives` 表是用户最频繁查询的分析表，但行数远少于 positions。

---

## 2. 完整字段设计

**Schema 文件：** `lib/teslamate/log/drive.ex`

### 2.1 主键与时间

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `id` | integer | PK，自增 | 主键 |
| `start_date` | utc_datetime_usec | NOT NULL | 行程开始时间（Tesla 设备时间戳，非数据库写入时间） |
| `end_date` | utc_datetime_usec | NULL | 行程结束时间（行程中为 NULL） |
| `inserted_at` | utc_datetime_usec | NOT NULL | Ecto 自动维护的记录创建时间 |
| `updated_at` | utc_datetime_usec | NOT NULL | 记录最近更新时间（close_drive 后更新） |

### 2.2 时长与距离

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `duration_min` | smallint | NULL | 行程时长（分钟），由 `end_date - start_date` 计算 |
| `start_km` | float | NULL | 行程开始时的里程表读数（km） |
| `end_km` | float | NULL | 行程结束时的里程表读数（km） |
| `distance` | float | NULL | 本次行程行驶距离（km）= `end_km - start_km` |

> **float vs numeric**：`start_km`、`end_km`、`distance` 使用 float 而非 numeric，因为里程表读数本身精度有限（小数点后 1 位），float 的精度已足够，且计算速度更快。

### 2.3 速度与功率

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `speed_max` | smallint | NULL | 行程最高速度（km/h） |
| `power_max` | smallint | NULL | 行程最大功率输出（kW，正值为放电驱动） |
| `power_min` | smallint | NULL | 行程最大能量回收功率（kW，负值为制动回收） |

> **`power_min` 的含义**：在所有 position 的 `power` 字段中取最小值（最负的值），代表制动时回收的最大瞬时功率，可用于评估再生制动效果。

### 2.4 电池续航

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `start_ideal_range_km` | numeric(6,2) | NULL，read_after_write | 行程开始时理想续航（km） |
| `end_ideal_range_km` | numeric(6,2) | NULL，read_after_write | 行程结束时理想续航（km） |
| `start_rated_range_km` | numeric(6,2) | NULL，read_after_write | 行程开始时 EPA 续航（km） |
| `end_rated_range_km` | numeric(6,2) | NULL，read_after_write | 行程结束时 EPA 续航（km） |

> **为什么有两套续航？** `ideal` 是 Tesla 算法估算的理想续航，`rated` 是 EPA 标准测试值。两者差值反映了驾驶习惯与标准测试的偏差。用户可在全局设置中选择显示哪种续航。

> **NULL 的情形**：使用 Streaming API 时，流式数据不包含 `ideal_battery_range_km`，此时这四个字段均为 NULL。

### 2.5 温度

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `outside_temp_avg` | numeric(4,1) | NULL，read_after_write | 行程期间平均车外温度（°C 精度到 0.1°） |
| `inside_temp_avg` | numeric(4,1) | NULL，read_after_write | 行程期间平均车内温度 |

> **`read_after_write`**：numeric 字段写入后从数据库回读，保证应用层精度一致性。

### 2.6 海拔

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `ascent` | smallint | NULL | 累计爬升高度（米），**上限 32,767 米** |
| `descent` | smallint | NULL | 累计下降高度（米），**上限 32,767 米** |

> **smallint 上限问题**：smallint 最大值 32,767，若行程累计爬升超过此值（极罕见，如反复登山），字段会被设为 0（NULL 处理后用 COALESCE 填 0）。详见第 10 节。

### 2.7 外键关联

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `car_id` | smallint | FK → cars，NOT NULL，INDEX，on_delete: delete_all | 所属车辆（删车时级联删除所有行程） |
| `start_position_id` | integer | FK → positions，NULL，on_delete: nilify | 行程第一个位置点 |
| `end_position_id` | integer | FK → positions，NULL，on_delete: nilify | 行程最后一个位置点 |
| `start_address_id` | integer | FK → addresses，NULL，on_delete: nilify | 行程起始地址 |
| `end_address_id` | integer | FK → addresses，NULL，on_delete: nilify | 行程结束地址 |
| `start_geofence_id` | integer | FK → geofences，NULL，on_delete: nilify | 行程起始地理围栏 |
| `end_geofence_id` | integer | FK → geofences，NULL，on_delete: nilify | 行程结束地理围栏 |

> **外键全部使用 nilify_all**：删除关联记录（addresses、positions、geofences）时，drives 中对应的外键字段置 NULL，drive 记录本身保留。这确保了行程历史的完整性，即使地址或位置被删除，行程数据依然存在。

---

## 3. 数据库索引与约束

```sql
-- 车辆索引（最常用的过滤条件）
CREATE INDEX drives_car_id_index ON drives (car_id);

-- 起终点位置索引（close_drive 查询时使用）
CREATE INDEX drives_start_position_id_index ON drives (start_position_id);
CREATE INDEX drives_end_position_id_index ON drives (end_position_id);

-- 地址索引（按地址统计行程时使用）
CREATE INDEX drives_start_address_id_index ON drives (start_address_id);
CREATE INDEX drives_end_address_id_index ON drives (end_address_id);

-- 地理围栏索引
CREATE INDEX drives_start_geofence_id_index ON drives (start_geofence_id);
CREATE INDEX drives_end_geofence_id_index ON drives (end_geofence_id);
```

**时间字段索引**：`start_date` 没有独立 BTREE 索引（Grafana 的 `$__timeFilter(start_date)` 会用到），但通过 `car_id` + 顺序扫描仍然高效，因为 drives 表行数很少（年级千条）。

---

## 4. Schema 演进历史

| 迁移版本 | 变更内容 | 设计背景 |
|----------|----------|----------|
| 20190330160000 | 初始建表，表名为 `trips` | MVP 阶段 |
| 20190415130705 | 新增 `start_address_id`、`end_address_id`（地址表外键化） | 从字符串存储改为规范化引用 |
| 20190812191616 | 表名 `trips` → `drives` | 与 Tesla 官方术语对齐 |
| 20190913175011 | 新增 `start_rated_range_km`、`end_rated_range_km` | 区分 ideal 和 rated 两套续航 |
| 20191003130650 | 新增 `start_position_id`、`end_position_id`、`start_geofence_id`、`end_geofence_id` | 支持地图可视化和地理围栏关联 |
| 20200203120311 | 外键级联行为调整：positions 删除时 drive_id 置 NULL（原为级联删除） | 保护原始位置数据 |
| 20200410112005 | address_id、position_id 字段精度调整（smallint → integer） | 支持更多行程/位置记录 |

**关键演进：2019-08 表重命名**

`trips` → `drives` 的重命名不仅是语义变化，也体现了项目与 Tesla 官方 API 术语体系的对齐（Tesla API 使用 `drive_state`）。

---

## 5. 行程生命周期总览

```
shift_state 变为 D/N/R
        ↓
start_drive() → INSERT drives(car_id, start_date) 仅2字段
insert_position(drive, attrs) → 首个位置点，drive_id 关联
        ↓
        ↓ [每 2.5s 或实时] 持续插入 positions
        ↓
shift_state 变为 P/nil（或超时/离线）
        ↓
close_drive() → 4路窗口函数聚合查询
  ├── 基础统计：count, start/end_position, temps, speeds, distance
  ├── 续航数据：start/end_ideal/rated_range（仅非流式）
  ├── 海拔计算：ascent/descent（LAG 差值累加）
  └── 地址/围栏：反向地理编码 start/end 位置
        ↓
验证：count ≥ 2 AND distance ≥ 0.01 km
  ├── 通过 → UPDATE drives（填充所有聚合字段）
  └── 不通过 → DELETE drives（删除无效行程）
```

---

## 6. 阶段一：行程开始（start_drive）

**代码位置：** `lib/teslamate/vehicles/vehicle.ex` + `lib/teslamate/log.ex`

### 6.1 触发条件

行程开始由 `shift_state` 字段驱动，该字段来自 Tesla API 的 `drive_state`：

| `shift_state` 值 | 含义 | 行程触发 |
|-----------------|------|---------|
| `"D"` | Drive（前进档） | ✅ 是 |
| `"N"` | Neutral（空档） | ✅ 是 |
| `"R"` | Reverse（倒车档） | ✅ 是 |
| `"P"` | Park（驻车档） | ❌ 否（行程结束） |
| `nil` | 未知/停车 | ❌ 否 |

### 6.2 两条触发路径

**路径 A：Streaming API（实时检测）**

```elixir
def handle_event(:info, {:stream, %Stream.Data{shift_state: shift} = stream_data},
                 :online, data)
    when shift in ~w(D N R) do
  Logger.info("Online / Start of drive initiated by streaming: #{inspect(stream_data)}")
  position = create_position(stream_data, data)
  {drive, data} = start_drive(position, data)
  {:next_state, {:driving, :available, drive}, data,
   [broadcast_summary(), schedule_fetch(0, data)]}
end
```

**路径 B：REST API 轮询（周期性检测）**

```elixir
def handle_event(:internal,
    {:update, {:online, %Vehicle{drive_state: %Drive{shift_state: shift}}}},
    :online, data)
    when shift in ~w(D N R) do
  Logger.info("Start of drive initiated by polling: #{inspect(vehicle)}")
  {drive, data} = start_drive(create_position(vehicle, data), data)
  {:next_state, {:driving, :available, drive}, data,
   [broadcast_summary(), schedule_fetch(driving_interval(), data)]}
end
```

> **Streaming 的优势**：流式检测延迟约 1 秒，轮询检测延迟最多 2.5 秒（`driving_interval()`）。对于短途行程，这 1.5 秒差异可能影响是否捕获到行程的第一个数据点。

### 6.3 start_drive 事务逻辑

```elixir
defp start_drive(position, %Data{car: car, deps: deps} = data) do
  {:ok, {drive, geofence}} =
    Repo.transaction(fn ->
      # 步骤1：创建行程记录（仅 car_id + start_date）
      {:ok, drive} = Log.start_drive(car)

      # 步骤2：插入第一个位置点（drive_id 关联）
      {:ok, _pos} = Log.insert_position(drive, position)

      # 步骤3：查找起始地理围栏（用于 MQTT 发布）
      geofence = Locations.find_geofence(position)

      {drive, geofence}
    end)

  now = DateTime.utc_now()
  # 更新 last_used（防止立即触发自动休眠）
  data = %Data{data | last_state_change: now, last_used: now, geofence: geofence}
  {drive, data}
end
```

**事务的必要性**：`start_drive` 和首个 `insert_position` 在同一事务中执行，确保行程记录和第一个位置点原子存在——要么都成功，要么都回滚，不存在有行程但无位置点的状态。

### 6.4 Log.start_drive 实现

```elixir
def start_drive(%Car{id: id}) do
  %Drive{car_id: id}
  |> Drive.changeset(%{start_date: DateTime.utc_now()})
  |> Repo.insert()
end
```

**初始写入的字段只有两个**：`car_id` 和 `start_date`。所有其他字段（距离、速度、温度等）在 `close_drive` 时才填充。这是典型的"预写入后聚合"模式。

---

## 7. 阶段二：行程进行中（position 持续写入）

### 7.1 驾驶中的状态机元组

运行时状态为三元组 `{:driving, status, drive}`：

| status 值 | 含义 |
|-----------|------|
| `:available` | API 正常，数据实时获取 |
| `{:unavailable, n}` | API 暂时不可用（n = 失败计数，0~15） |
| `{:offline, last_response}` | 持续离线（含最后已知车辆状态） |

### 7.2 位置点写入频率

| 采集方式 | 频率 | 触发机制 |
|---------|------|---------|
| Streaming API | 实时（状态变化即推送） | `handle_info({:stream, data})` |
| REST API 轮询 | 每 2.5 秒 | `schedule_fetch(driving_interval(), data)` |
| Streaming + 轮询并行 | 流式实时 + 轮询补充 | 两条路径共存，互为补充 |

### 7.3 驾驶中每个位置点捕获的字段

```elixir
defp create_position(%Vehicle{} = v, %Data{elevation: elevation}) do
  %{
    date:     parse_timestamp(v.drive_state.timestamp),
    latitude:  v.drive_state.latitude,
    longitude: v.drive_state.longitude,
    speed:     Convert.mph_to_kmh(v.drive_state.speed),    # mph → km/h
    power:     v.drive_state.power,
    odometer:  Convert.miles_to_km(v.drive_state.odometer), # miles → km
    ideal_battery_range_km: Convert.miles_to_km(v.charge_state.ideal_battery_range),
    est_battery_range_km:   Convert.miles_to_km(v.charge_state.est_battery_range),
    rated_battery_range_km: Convert.miles_to_km(v.charge_state.battery_range),
    battery_level:          v.charge_state.battery_level,
    usable_battery_level:   v.charge_state.usable_battery_level,
    outside_temp:  v.climate_state.outside_temp,
    inside_temp:   v.climate_state.inside_temp,
    fan_status:    v.climate_state.fan_status,
    is_climate_on: v.climate_state.is_climate_on,
    is_rear_defroster_on:  v.climate_state.is_rear_defroster_on,
    is_front_defroster_on: v.climate_state.is_front_defroster_on,
    driver_temp_setting:    v.climate_state.driver_temp_setting,
    passenger_temp_setting: v.climate_state.passenger_temp_setting,
    battery_heater:         v.climate_state.battery_heater,
    battery_heater_on:      v.climate_state.battery_heater_on,
    battery_heater_no_power: v.climate_state.battery_heater_no_power,
    tpms_pressure_fl: v.vehicle_state.tpms_pressure_fl,
    tpms_pressure_fr: v.vehicle_state.tpms_pressure_fr,
    tpms_pressure_rl: v.vehicle_state.tpms_pressure_rl,
    tpms_pressure_rr: v.vehicle_state.tpms_pressure_rr,
    elevation: elevation  # 来自 SRTM 缓存或 Streaming API
  }
end
```

**单位转换均在写入前完成**：Tesla API 统一使用英制单位（mph、miles），TeslaMate 统一转换为公制后存储，避免在查询时重复换算。

---

## 8. 阶段三：行程关闭（close_drive 聚合计算）

**代码位置：** `lib/teslamate/log.ex`，函数 `close_drive/2`

这是整个系统中**最复杂的一个函数**，通过 4 路子查询 + 窗口函数将数百条 positions 记录压缩为一行 drive 摘要。

### 8.1 触发条件

```
shift_state 变为 "P" 或 nil（停车）
  → 状态机退出 {:driving, ...} 状态
  → 调用 Log.close_drive(drive)

或 15 分钟离线超时
  → timeout_drive(drive, data)
  → 调用 Log.close_drive(drive, lookup_address: false)
```

### 8.2 子查询 1：基础统计（ALL positions）

```elixir
from p in Position,
  select: %{
    count:            count()              |> over(:w),
    start_position_id: first_value(p.id)  |> over(:w),
    end_position_id:  last_value(p.id)    |> over(:w),
    outside_temp_avg: avg(p.outside_temp) |> over(:w),
    inside_temp_avg:  avg(p.inside_temp)  |> over(:w),
    speed_max:        max(p.speed)         |> over(:w),
    power_max:        max(p.power)         |> over(:w),
    power_min:        min(p.power)         |> over(:w),
    start_date:       first_value(p.date)  |> over(:w),
    end_date:         last_value(p.date)   |> over(:w),
    start_km:         first_value(p.odometer) |> over(:w),
    end_km:           last_value(p.odometer)  |> over(:w),
    distance: (last_value(p.odometer) |> over(:w)) -
              (first_value(p.odometer) |> over(:w)),
    duration_min: fragment(
      "round(extract(epoch from (? - ?)) / 60)::integer",
      last_value(p.date) |> over(:w),
      first_value(p.date) |> over(:w)
    )
  },
  windows: [w: [order_by: fragment(
    "? RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", p.date
  )]],
  where: p.drive_id == ^id,
  limit: 1
```

**窗口函数语义：**
- `WINDOW w` 覆盖整个结果集（RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING）
- `ORDER BY date` 确保 `first_value` 取时间最早的记录，`last_value` 取时间最晚的
- 所有聚合在一次扫描内完成，避免多次 COUNT/AVG 查询

### 8.3 子查询 2：续航数据（仅非流式 positions）

```elixir
from p in Position,
  select: %{
    start_ideal_range_km: first_value(p.ideal_battery_range_km) |> over(:w),
    end_ideal_range_km:   last_value(p.ideal_battery_range_km)  |> over(:w),
    start_rated_range_km: first_value(p.rated_battery_range_km) |> over(:w),
    end_rated_range_km:   last_value(p.rated_battery_range_km)  |> over(:w)
  },
  windows: [w: [order_by: fragment(
    "? RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", p.date
  )]],
  where:
    p.drive_id == ^id and
    not is_nil(p.ideal_battery_range_km) and
    not is_nil(p.odometer),
  limit: 1
```

**过滤条件 `ideal_battery_range_km IS NOT NULL AND odometer IS NOT NULL`：**

Streaming API 不提供 `ideal_battery_range_km`，因此流式采集的 positions 此字段为 NULL。这个过滤确保续航计算只使用 REST API 采集的高质量数据点。

### 8.4 子查询 3 & 4：爬升/下降计算

```elixir
# 子查询3：计算逐点高度差（LAG 函数）
elevation_diffs =
  from p in Position,
    select: %{
      elevation_diff:
        p.elevation - (lag(p.elevation) |> over(order_by: [asc: p.date]))
    },
    where: p.drive_id == ^id and not is_nil(p.elevation)

# 子查询4：累加正差值（爬升）和负差值绝对值（下降），加上限保护
from e in subquery(elevation_diffs),
  select: %{
    elevation_gains:
      fragment("""
        COALESCE(NULLIF(LEAST(
          SUM(CASE WHEN ? > 0 THEN ? ELSE 0 END), 32768
        ), 32768), 0)
      """, e.elevation_diff, e.elevation_diff),
    elevation_losses:
      fragment("""
        COALESCE(NULLIF(LEAST(
          SUM(CASE WHEN ? < 0 THEN ABS(?) ELSE 0 END), 32768
        ), 32768), 0)
      """, e.elevation_diff, e.elevation_diff)
  }
```

### 8.5 四路结果合并

```elixir
# 用 Elixir 层合并四个子查询结果
attrs =
  %{}
  |> Map.merge(drive_data)
  |> Map.merge(non_streamed_data || %{})  # 若无非流式数据则保持 nil
  |> Map.put(:ascent, elevation_data.elevation_gains)
  |> Map.put(:descent, elevation_data.elevation_losses)
```

---

## 9. 行程有效性验证

```elixir
case Repo.one(query) do
  # 有效行程：至少 2 个位置点 AND 行驶距离 ≥ 0.01 km（10 米）
  %{count: count, distance: distance} = attrs
    when count >= 2 and distance >= 0.01 ->
    # 查询起终点地址（可跳过，如导入模式）
    # 查询起终点地理围栏
    # UPDATE drives 填充所有聚合字段
    drive |> Drive.changeset(attrs) |> Repo.update()

  # 无效行程：位置点太少或距离太短
  _ ->
    # DELETE drives 记录
    # positions 的 drive_id 通过 nilify 自动置 NULL
    drive |> Drive.changeset(%{distance: 0, duration_min: 0}) |> Repo.delete()
end
```

**两个验证条件的设计原意：**

| 条件 | 值 | 过滤的场景 |
|------|-----|-----------|
| `count >= 2` | 至少 2 个位置点 | 防止单点"行程"（如误触 D 档立即挂回 P 档） |
| `distance >= 0.01 km` | 至少 10 米 | 防止停车场内微小移动被记录为行程 |

**删除后的数据状态：**

```
DELETE FROM drives WHERE id = ?
  → positions.drive_id = nil（nilify_all）
  → positions 记录保留（原始数据不丢）
  → 行程记录消失，positions 变成"无主"数据
```

---

## 10. 爬升/下降的计算算法

**核心：PostgreSQL `LAG` 窗口函数**

```sql
SELECT
  elevation - LAG(elevation) OVER (ORDER BY date ASC) AS elevation_diff
FROM positions
WHERE drive_id = $1 AND elevation IS NOT NULL
```

`LAG(elevation)` 取上一行的 elevation 值，两者相减得到相邻位置点的高度差。

**累加逻辑：**

```
对每对相邻位置点 (P_n, P_{n+1})：
  diff = P_{n+1}.elevation - P_n.elevation

  if diff > 0: ascent += diff     （爬升）
  if diff < 0: descent += |diff|  （下降）
  if diff = 0: 忽略               （平路）
```

**smallint 溢出保护：**

```sql
COALESCE(
  NULLIF(
    LEAST(SUM(CASE WHEN diff > 0 THEN diff ELSE 0 END), 32768),
    32768
  ),
  0
)
```

逐步解析：
1. `SUM(...)` → 累计爬升米数
2. `LEAST(..., 32768)` → 若超过 32768，截断为 32768
3. `NULLIF(..., 32768)` → 若等于 32768（溢出标记），转为 NULL
4. `COALESCE(..., 0)` → NULL 转为 0（表示数据溢出，无法正确显示）

**数据来源对爬升计算的影响：**

| 数据来源 | elevation 字段 | 爬升计算结果 |
|---------|---------------|-------------|
| Streaming API | Tesla 直接上报，位置点间隔短 | 精度高，但可能有 Tesla 传感器噪声 |
| REST API + SRTM | 异步回填，30 米分辨率 | 精度取决于 SRTM 数据质量 |
| REST API 未回填 | NULL | 爬升计算结果为 0（无数据） |

---

## 11. 能耗效率计算公式

TeslaMate 提供两种效率计算方式，在 Grafana 仪表盘中可选择：

### 11.1 方式 A：按里程（简单）

```
efficiency = distance_km / range_diff_km
```

其中：
- `range_diff_km` = `start_ideal_range_km - end_ideal_range_km`（消耗的续航）
- 单位：km/kWh（等效）

**能耗（kWh）：**
```sql
range_diff_km * car.efficiency AS consumption_kWh
range_diff_km * car.efficiency / distance_km * 100 AS consumption_per_100km
```

### 11.2 方式 B：坡度修正（物理模型）

```
efficiency =
  distance_km × car_efficiency
  ÷ (
    range_diff_km × car_efficiency          -- 实际消耗能量
    + 2100 × 0.85 × 9.81 × descent_m / 3,600,000  -- 下坡回收能量
    - 2100 × 9.81 × ascent_m / 3,600,000   -- 上坡额外消耗能量
  )
```

**物理常数说明：**

| 常数 | 值 | 含义 |
|------|----|------|
| `2100` | kg | 车辆质量（Model 3/Y 近似值） |
| `0.85` | — | 再生制动效率（85%，典型值） |
| `9.81` | m/s² | 重力加速度 |
| `3,600,000` | — | J → kWh 换算（3.6 × 10⁶） |

**坡度修正的意义：**

同样消耗 10 kWh 电量：
- 平路行驶 A km
- 下坡行驶（有势能回收）可以跑更远
- 上坡行驶（克服重力做功）跑得更近

坡度修正后的效率排除了地形影响，更真实反映车辆本身的能耗特性，便于不同路线之间的公平对比。

### 11.3 Grafana SQL（坡度修正版）

```sql
CASE
  WHEN range_diff > 0 AND '$efficiency' = 'by distance' THEN
    distance / range_diff

  WHEN '$efficiency' = 'slope-adjusted' THEN
    distance * car_efficiency
    / NULLIF((
      (range_diff) * car_efficiency
      + 2100 * 0.85 * 9.81 * descent / 3600 / 1000
      - 2100 * 9.81 * ascent / 3600 / 1000
    ), 0)

  ELSE NULL
END AS efficiency
```

---

## 12. 车辆效率因子的自动标定

`drives` 表中 efficiency 计算依赖 `cars.efficiency` 字段（Wh/km），该值由 TeslaMate 从充电会话数据自动标定。

**代码位置：** `lib/teslamate/log.ex`，函数 `recalculate_efficiency/3`

### 12.1 标定逻辑

```elixir
# 从充电记录中推算效率：充入的电量 / 增加的续航 = Wh/km
query =
  from c in ChargingProcess,
    select: {
      round(
        c.charge_energy_added /
        nullif(field(c, ^end_range) - field(c, ^start_range), 0),
        ^precision
      ),
      count()
    },
    where:
      c.car_id == ^id and
      c.duration_min > 10 and          # 排除极短充电（噪声）
      c.end_battery_level <= 95 and    # 排除接近满电的充电（BMS 节流影响）
      not is_nil(field(c, ^end_range)) and
      not is_nil(field(c, ^start_range)) and
      c.charge_energy_added > 0.0,
    group_by: 1,
    order_by: [desc: 2],  # 按频率排序，取最常见的值
    limit: 1
```

**精度策略：**
- 历史充电 ≥ 8 次：精度 3 位小数（如 0.138 kWh/km = 138 Wh/km）
- 历史充电 ≥ 4 次：精度 4 位小数
- 历史充电 ≥ 2 次：精度 5 位小数
- 历史充电 < 2 次：使用默认值

**触发时机：**
- 每次充电会话完成后
- 用户在设置页手动触发
- 应用启动时全量重算

---

## 13. 离线行驶处理机制

**代码位置：** `lib/teslamate/vehicles/vehicle.ex`

### 13.1 状态机转换链

```
正常行驶：{:driving, :available, drive}
        ↓ API 请求失败 1 次
{:driving, {:unavailable, 0}, drive}  — 5 秒后重试
        ↓ 继续失败，计数递增
{:driving, {:unavailable, 1~14}, drive}
        ↓ 连续失败 15 次（约 75 秒）
{:driving, {:offline, last_response}, drive}  — 30 秒后重试
        ↓ 重新联网
根据条件选择以下之一：
  A. 恢复行驶（续航未增加）
  B. 创建离线充电记录（续航增加 > 5 km AND 离线 ≥ 5 分钟）
  C. 强制关闭行程（离线 ≥ 15 分钟 AND 无充电）
```

### 13.2 重新上线后的三种处理

```elixir
cond do
  # 情形 B：发现续航增加（离线期间充电）
  has_gained_range? and offline_min >= 5 ->
    # 关闭现有行程（timeout_drive）
    # 创建离线充电会话（start/complete_charging_process）
    # 返回 :online 状态

  # 情形 C：长时间离线，无充电
  not has_gained_range? and offline_min >= @drive_timeout_min ->
    # 关闭现有行程
    # 返回 :start 重新评估

  # 情形 A：短时离线，恢复正常
  not is_nil(drive) ->
    {:next_state, {:driving, :available, drive}, data,
     [broadcast_summary(), schedule_fetch(driving_interval(), data)]}
end
```

**续航增加的判断：**
```elixir
has_gained_range? =
  nil not in [now.charge_state.ideal_battery_range,
              last.charge_state.ideal_battery_range] and
  (now.charge_state.ideal_battery_range -
   last.charge_state.ideal_battery_range) > 5.0
# 单位：英里（API 原始值），约等于 8 km
```

---

## 14. 行程超时强制关闭

**常量：** `@drive_timeout_min = 15`（第 32 行）

### 14.1 超时触发流程

```elixir
defp timeout_drive(drive, %Data{} = data) do
  {:ok, %Drive{distance: km, duration_min: min}} =
    Log.close_drive(drive, lookup_address: !data.import?)

  Logger.info(
    "Driving / Timeout / #{km && round(km)} km – #{min} min",
    car_id: data.car.id
  )
end
```

### 14.2 超时后的行程质量

超时关闭的行程与正常关闭行程完全相同的聚合计算——若已收集到足够位置点（≥ 2，且距离 ≥ 0.01 km），行程被正常保存；否则被删除。

超时行程的典型特征：
- `end_date` 为离线前最后一个位置点的时间（而非真实停车时间）
- 可能缺少行程结束时的续航读数
- 地址查询在超时时可能被跳过（若设置 `lookup_address: false`）

---

## 15. Streaming API 与轮询模式的差异

| 维度 | Streaming API | REST API 轮询 |
|------|--------------|--------------|
| 位置更新频率 | 实时（状态变化即推送） | 每 2.5 秒 |
| `ideal_battery_range_km` | ❌ 无（NULL） | ✅ 有 |
| `elevation` | ✅ 直接可用 | ❌ 需 SRTM 异步回填 |
| 气候数据 | ❌ 无 | ✅ 有 |
| 胎压数据 | ❌ 无 | ✅ 有 |
| 起终点续航 | NULL（drives 表） | 有值 |
| 爬升计算 | 使用 Tesla 提供的 elevation | 依赖 SRTM 补充 |

**对 `close_drive` 的影响：**

```
Streaming 行程：
  → start_ideal_range_km = NULL（子查询2无结果）
  → end_ideal_range_km = NULL
  → ascent/descent = 0（除非 SRTM 事后补充了 elevation）

REST 轮询行程：
  → 所有续航字段有值
  → ascent/descent 在 SRTM 回填 elevation 后准确
```

---

## 16. Log 模块行程函数详解

**代码位置：** `lib/teslamate/log.ex`

| 函数 | 签名 | 说明 |
|------|------|------|
| `start_drive/1` | `(%Car{})` | 创建行程记录，仅写入 car_id + start_date |
| `close_drive/2` | `(%Drive{}, opts)` | 聚合计算，验证，更新或删除行程 |
| `insert_position/2` | `(%Drive{}, attrs)` | 写入带 drive_id 的位置点 |
| `insert_position/2` | `(%Car{}, attrs)` | 写入不带 drive_id 的位置点 |
| `get_latest_position/0` | `()` | 获取全局最新位置点 |
| `get_latest_position/1` | `(%Car{})` | 获取指定车辆最新位置点 |
| `get_positions_without_elevation/2` | `(min_id, opts)` | 批量获取缺 elevation 的位置点（Terrain 服务使用） |
| `update_position/2` | `(%Position{}, attrs)` | 更新位置点（用于回填 elevation） |

### 16.1 close_drive 选项

```elixir
Log.close_drive(drive, lookup_address: true)  # 默认：查询地址
Log.close_drive(drive, lookup_address: false) # 导入或超时时：跳过地址查询
```

---

## 17. GPX 导出

**路由：** `GET /drive/:id/gpx`  
**代码位置：** `lib/teslamate_web/controllers/drive_controller.ex`

### 17.1 控制器逻辑

```elixir
def gpx(conn, %{"id" => id}) do
  drive =
    Drive
    |> Repo.get(id)
    |> Repo.preload(positions: from(p in Position, order_by: [asc: p.date]))

  case drive do
    nil   -> send_resp(conn, 404, "Drive not found")
    drive ->
      filename = "#{drive.start_date}.gpx"
      conn
      |> put_resp_content_type("application/xml")
      |> put_resp_header(
           "content-disposition",
           ~s(attachment; filename="#{filename}")
         )
      |> render("gpx.xml", drive: drive)
  end
end
```

### 17.2 GPX XML 模板

```xml
<?xml version="1.0"?>
<gpx xmlns="http://www.topografix.com/GPX/1/1"
     xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
     version="1.1"
     creator="Teslamate"
     xsi:schemaLocation="http://www.topografix.com/GPX/1/1
                         http://www.topografix.com/GPX/1/1/gpx.xsd">
  <trk>
    <name><%= DateTime.to_iso8601(@drive.start_date) %></name>
    <trkseg>
      <%= for position <- @drive.positions do %>
      <trkpt lat="<%= position.latitude %>" lon="<%= position.longitude %>">
        <%= if not is_nil(position.elevation) do %>
        <ele><%= position.elevation %></ele>
        <% end %>
        <time><%= DateTime.to_iso8601(position.date) %></time>
      </trkpt>
      <% end %>
    </trkseg>
  </trk>
</gpx>
```

### 17.3 GPX 格式规范

| 元素 | 来源 | 必填 |
|------|------|------|
| `trkpt lat` | `positions.latitude` | ✅ |
| `trkpt lon` | `positions.longitude` | ✅ |
| `ele` | `positions.elevation` | 仅非 NULL 时输出 |
| `time` | `positions.date`（ISO 8601） | ✅ |
| `trk/name` | `drives.start_date`（ISO 8601） | ✅ |

**文件命名：** `2024-04-20T08:30:00.000000Z.gpx`

**兼容性：** 标准 GPX 1.1 格式，兼容 Garmin、Strava、Google Earth、komoot 等主流平台。

---

## 18. MQTT 发布集成

**代码位置：** `lib/teslamate/mqtt/pubsub/vehicle_subscriber.ex`

行程中实时发布的 MQTT Topics（所有字段均为 `teslamate/cars/{id}/{field}` 格式）：

### 18.1 行程状态字段

| Topic 字段 | 示例值 | 说明 |
|-----------|--------|------|
| `state` | `"driving"` | 当前状态 |
| `since` | `"2024-04-20T08:30:00Z"` | 当前状态开始时间 |
| `shift_state` | `"D"` | 当前档位 |

### 18.2 实时行驶数据

| Topic 字段 | 示例值 | 说明 |
|-----------|--------|------|
| `speed` | `"85"` | 当前速度（km/h） |
| `power` | `"45"` | 当前功率（kW） |
| `odometer` | `"12345.67"` | 累计里程（km） |
| `elevation` | `"150"` | 当前海拔（米） |
| `heading` | `"270"` | 行驶方向（度） |

### 18.3 位置与地理信息

| Topic 字段 | 示例值 | 说明 |
|-----------|--------|------|
| `latitude` | `"40.7128"` | 当前纬度 |
| `longitude` | `"-74.0060"` | 当前经度 |
| `location` | `{"latitude": 40.71, "longitude": -74.00}` | JSON 格式位置 |
| `geofence` | `"Home"` | 当前地理围栏名（或空） |
| `active_route` | JSON | 导航目标信息 |

### 18.4 电池状态（行驶中持续更新）

| Topic 字段 | 示例值 | 说明 |
|-----------|--------|------|
| `battery_level` | `"78"` | 当前电量 % |
| `usable_battery_level` | `"76"` | 可用电量 % |
| `ideal_battery_range_km` | `"380.5"` | 理想续航 |
| `rated_battery_range_km` | `"358.2"` | EPA 续航 |
| `est_battery_range_km` | `"352.1"` | 估算续航 |

**MQTT 特性：**
- QoS Level 1（至少一次投递）
- 大多数字段 Retained = true
- 行驶中每 2.5 秒更新一次（与位置点写入同步）

---

## 19. 前端 UI 展示

### 19.1 实时行驶状态（CarLive.Summary）

行驶中仪表盘实时展示的字段（来自 VehicleSummary 广播）：

| UI 元素 | 数据来源 |
|---------|---------|
| 状态标签 "driving" | 运行时状态 |
| 行驶时长 | `DateTime.utc_now() - state.since`（每秒更新） |
| 当前速度 "85 km/h" | `positions.speed` |
| 当前功率 "+45 kW" | `positions.power` |
| 电量 "78%" | `positions.battery_level` |
| 预计续航 "380 km" | `positions.ideal_battery_range_km` |
| 当前位置（地图标记） | `positions.latitude + longitude` |
| 地理围栏标签 | `geofence.name`（实时查找） |

### 19.2 实时更新链路

```
insert_position(drive, attrs) → DB 写入
        ↓
Vehicle 状态机更新 last_response
        ↓
broadcast_summary() → PubSub 广播 VehicleSummary
        ↓
CarLive.Summary 进程接收 (handle_info)
        ↓
socket.assigns 更新
        ↓
LiveView diff → WebSocket → 浏览器
（仅更新变化的 DOM 节点）
```

### 19.3 行驶结束后的仪表盘变化

```
close_drive() 完成
        ↓
Vehicle 广播 summary（state = :online）
        ↓
CarLive 更新状态标签为 "online"
        ↓
显示"上次行程"摘要（来自 drives 表）：
  - 起终点地址
  - 距离
  - 时长
  - 消耗电量
```

---

## 20. Grafana 仪表盘查询

### 20.1 行程列表（drives.json）—— 最复杂查询

```sql
WITH data AS (
  SELECT
    drives.id as drive_id,
    start_date,
    -- 地址显示：优先围栏名，其次 POI 名，最后 road + city
    COALESCE(start_geofence.name,
      CONCAT_WS(', ',
        COALESCE(start_address.name,
          NULLIF(CONCAT_WS(' ', start_address.road, start_address.house_number), '')),
        start_address.city)
    ) AS start_address,
    COALESCE(end_geofence.name,
      CONCAT_WS(', ',
        COALESCE(end_address.name,
          NULLIF(CONCAT_WS(' ', end_address.road, end_address.house_number), '')),
        end_address.city)
    ) AS end_address,
    duration_min,
    distance,
    start_position.battery_level AS start_battery_level,
    end_position.battery_level   AS end_battery_level,
    -- 续航消耗（支持 ideal / rated 切换）
    start_${preferred_range}_range_km - end_${preferred_range}_range_km AS range_diff,
    car.efficiency AS car_efficiency,
    outside_temp_avg,
    -- 平均速度（处理 duration_min = 0 的边缘情况）
    distance / COALESCE(NULLIF(duration_min, 0) * 60,
                        EXTRACT(EPOCH FROM (end_date - start_date))) * 3600 AS avg_speed,
    speed_max,
    power_max,
    ascent,
    descent
  FROM drives
  LEFT JOIN addresses start_address ON start_address_id = start_address.id
  LEFT JOIN addresses end_address   ON end_address_id   = end_address.id
  LEFT JOIN positions start_position ON start_position_id = start_position.id
  LEFT JOIN positions end_position   ON end_position_id   = end_position.id
  LEFT JOIN geofences start_geofence ON start_geofence_id = start_geofence.id
  LEFT JOIN geofences end_geofence   ON end_geofence_id   = end_geofence.id
  LEFT JOIN cars car ON car.id = drives.car_id
  WHERE $__timeFilter(start_date)
    AND drives.car_id = $car_id
    AND convert_km(distance::numeric, '$length_unit') >= $min_dist
),

-- 判断是否存在续航减少场景（LFP 电池在低温时）
reduced_range_info AS (
  SELECT
    drive_id,
    CASE WHEN sum(CASE WHEN battery_level - usable_battery_level > 0
                       THEN 1 ELSE 0 END)::numeric / count(*) > 0.25
         THEN true ELSE false
    END AS reduced_range
  FROM positions p
  WHERE $__timeFilter(date) AND car_id = $car_id
    AND p.ideal_battery_range_km IS NOT NULL
  GROUP BY p.drive_id
)

SELECT
  data.*,
  reduced_range,
  -- 效率计算（两种模式）
  CASE
    WHEN range_diff > 0 AND 'by distance' = '$efficiency' THEN
      distance / range_diff
    WHEN 'slope-adjusted' = '$efficiency' THEN
      distance * car_efficiency / NULLIF((
        range_diff * car_efficiency
        + 2100 * 0.85 * 9.81 * descent / 3600 / 1000
        - 2100 * 9.81 * ascent / 3600 / 1000
      ), 0)
    ELSE NULL
  END AS efficiency,
  range_diff * car_efficiency AS consumption_kWh,
  range_diff * car_efficiency / convert_km(distance::numeric, '$length_unit') * 1000
    AS consumption_kWh_per_unit
FROM data
LEFT JOIN reduced_range_info ON data.drive_id = reduced_range_info.drive_id
WHERE start_address ILIKE '%$location%' OR end_address ILIKE '%$location%'
ORDER BY data.drive_id DESC
```

### 20.2 行程统计（drive-stats.json）

```sql
SELECT
  date_trunc('month', start_date) AS month,
  count(*) AS trips,
  sum(distance) AS total_km,
  sum(duration_min) AS total_minutes,
  avg(speed_max) AS avg_max_speed,
  sum((start_ideal_range_km - end_ideal_range_km) * car.efficiency)
    AS total_consumption_kWh
FROM drives
LEFT JOIN cars ON cars.id = drives.car_id
WHERE car_id = $car_id AND $__timeFilter(start_date)
GROUP BY 1
ORDER BY 1
```

### 20.3 行程地图（trip.json）

```sql
SELECT
  p.date,
  p.latitude,
  p.longitude,
  p.speed,
  p.power,
  p.battery_level
FROM positions p
WHERE p.drive_id = $drive_id
ORDER BY p.date ASC
```

用于在地图面板上绘制 GPS 轨迹，颜色可按速度或功率渐变。

### 20.4 效率趋势（efficiency.json）

```sql
SELECT
  start_date,
  distance,
  (start_ideal_range_km - end_ideal_range_km) * car.efficiency AS consumption_kWh,
  (start_ideal_range_km - end_ideal_range_km) * car.efficiency
    / NULLIF(distance, 0) * 100 AS kWh_per_100km,
  outside_temp_avg
FROM drives
LEFT JOIN cars ON cars.id = drives.car_id
WHERE car_id = $car_id
  AND $__timeFilter(start_date)
  AND distance > 0
ORDER BY start_date
```

---

## 21. 历史数据导入（Import 模块）

**代码位置：** `lib/teslamate/import/`

### 21.1 导入触发

环境变量 `IMPORT_DIR` 指向包含 CSV 文件的目录。TeslaMate 启动时检测目录，若存在有效文件则进入导入模式。

### 21.2 导入模式下的 drives 处理差异

| 行为 | 正常模式 | 导入模式 |
|------|---------|---------|
| 地址查询 | 同步查询 | **跳过**（`lookup_address: false`） |
| 轮询间隔 | 2.5 秒 | **即时**（`schedule_fetch(0, ...)` ） |
| Terrain 海拔 | 异步回填 | **跳过** |
| Repair 修复 | 定期运行 | **导入完成后触发** |

### 21.3 导入后的数据修复

导入完成后：
1. `Repair.trigger_run()` 立即触发地址补全
2. `Terrain` 服务定期回填 elevation
3. `recalculate_efficiencies()` 重算车辆效率因子

---

## 22. 完整数据流图

```
┌─────────────────────────────────────────────────────────────────────┐
│                      Tesla Cloud API                                │
│   drive_state.shift_state: "D"/"N"/"R"                             │
│   (REST 轮询每 2.5s 或 Streaming 实时)                              │
└───────────────────────────────┬─────────────────────────────────────┘
                                │ shift_state ∈ {D, N, R}
                                ▼
          ┌──────────────────────────────────────────────┐
          │      Vehicle GenStateMachine                 │
          │  状态：{:driving, status, %Drive{}}          │
          │                                              │
          │  status:                                     │
          │    :available      — 正常行驶               │
          │    {:unavailable, n} — 临时离线（0~15次）   │
          │    {:offline, last} — 持续离线               │
          └──────────────────────┬───────────────────────┘
                                 │
              ┌──────────────────┼──────────────────────┐
              ▼                  ▼                      ▼
      start_drive()      insert_position(drive, .)  close_drive()
      INSERT drives      每 2.5s / 实时             行程结束时
      (car_id,           INSERT positions           或超时后
       start_date)       (drive_id 关联)
              │
              │ 4路窗口函数聚合
              │ ┌─────────────────────────────────────────────┐
              │ │ 子查询1：count, start/end_pos, temps, speed  │
              │ │ 子查询2：start/end_range（非流式）            │
              │ │ 子查询3：LAG 逐差高度                         │
              │ │ 子查询4：SUM 爬升/下降，含溢出保护            │
              │ └─────────────────────────────────────────────┘
              │         ↓ 验证（≥2 positions AND ≥0.01 km）
              │    通过                   不通过
              │     ↓                       ↓
              │  UPDATE drives           DELETE drives
              │  + 地址查询              （无效行程）
              │  + 围栏关联
              │
        ┌─────┴──────────────────────────────────────────────┐
        │                    │                              │
        ▼                    ▼                              ▼
  PubSub 广播         MQTT 发布              Grafana 仪表盘
  VehicleSummary      state = "driving"→    drives 表直查
  LiveView 更新        "online"              LEFT JOIN addresses
                      speed, lat, lng...     + positions
                      50+ topics            + geofences
                                             + cars
                      │
                      ▼
                 GPX 导出
                 /drive/:id/gpx
                 positions WHERE drive_id = ?
                 ORDER BY date ASC
```

---

## 23. 核心 SQL 查询分析

### 23.1 行程创建（最轻量）

```sql
INSERT INTO drives (car_id, start_date, inserted_at, updated_at)
VALUES ($1, $2, NOW(), NOW())
RETURNING *
```

### 23.2 行程关闭聚合（最复杂）

```sql
-- 完整的 close_drive 聚合 SQL

-- 基础统计
WITH d0 AS (
  SELECT
    count()                                  OVER w AS count,
    first_value(id)                          OVER w AS start_position_id,
    last_value(id)                           OVER w AS end_position_id,
    avg(outside_temp)                        OVER w AS outside_temp_avg,
    avg(inside_temp)                         OVER w AS inside_temp_avg,
    max(speed)                               OVER w AS speed_max,
    max(power)                               OVER w AS power_max,
    min(power)                               OVER w AS power_min,
    first_value(date)                        OVER w AS start_date,
    last_value(date)                         OVER w AS end_date,
    first_value(odometer)                    OVER w AS start_km,
    last_value(odometer)                     OVER w AS end_km,
    last_value(odometer)  OVER w
    - first_value(odometer) OVER w           AS distance,
    round(extract(epoch from (
      last_value(date) OVER w - first_value(date) OVER w
    )) / 60)::integer                        AS duration_min
  FROM positions
  WHERE drive_id = $1
  WINDOW w AS (ORDER BY date
    RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  LIMIT 1
),

-- 续航数据（仅 REST API 采集的位置点）
d1 AS (
  SELECT
    first_value(ideal_battery_range_km) OVER w AS start_ideal_range_km,
    last_value(ideal_battery_range_km)  OVER w AS end_ideal_range_km,
    first_value(rated_battery_range_km) OVER w AS start_rated_range_km,
    last_value(rated_battery_range_km)  OVER w AS end_rated_range_km
  FROM positions
  WHERE drive_id = $1
    AND ideal_battery_range_km IS NOT NULL
    AND odometer IS NOT NULL
  WINDOW w AS (ORDER BY date
    RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
  LIMIT 1
),

-- 高度差计算（LAG）
e0 AS (
  SELECT
    elevation - LAG(elevation) OVER (ORDER BY date ASC) AS elevation_diff
  FROM positions
  WHERE drive_id = $1 AND elevation IS NOT NULL
),

-- 爬升/下降累加（含溢出保护）
e AS (
  SELECT
    COALESCE(NULLIF(LEAST(
      SUM(CASE WHEN elevation_diff > 0 THEN elevation_diff ELSE 0 END),
      32768), 32768), 0) AS elevation_gains,
    COALESCE(NULLIF(LEAST(
      SUM(CASE WHEN elevation_diff < 0 THEN ABS(elevation_diff) ELSE 0 END),
      32768), 32768), 0) AS elevation_losses
  FROM e0
)

SELECT
  d0.*,
  d1.start_ideal_range_km,
  d1.end_ideal_range_km,
  d1.start_rated_range_km,
  d1.end_rated_range_km,
  e.elevation_gains  AS ascent,
  e.elevation_losses AS descent
FROM d0, d1, e
```

### 23.3 超时关闭（不查地址）

```sql
-- 与 close_drive 相同，但跳过反向地理编码
-- 即不执行：Locations.find_address(start_pos) / find_address(end_pos)
```

### 23.4 GPX 导出

```sql
SELECT p.id, p.latitude, p.longitude, p.elevation, p.date
FROM positions p
WHERE p.drive_id = $1
ORDER BY p.date ASC
```

---

## 24. 数据量估算

### 24.1 单车年度 drives 估算

| 使用模式 | 每天行程次数 | 年度行程数 |
|---------|------------|----------|
| 上下班通勤 | 2 次/天 | 500 |
| 多点出行 | 4 次/天 | 1,000 |
| 商务/网约车 | 10+ 次/天 | 2,500+ |

### 24.2 存储空间

每条 drives 记录约 **200–300 字节**（含所有外键和索引）。

| 时间跨度 | 行数（正常使用） | 存储 |
|---------|----------------|------|
| 1 年 | ~700 | < 1 MB |
| 5 年 | ~3,500 | ~3 MB |
| 10 年 | ~7,000 | ~6 MB |

`drives` 表是存储量最小的分析表，但查询价值极高。

### 24.3 驾驶数据完整生命周期

```
一次 30 分钟通勤行程的数据规模：

positions 采集数（2.5s 间隔）：
  30 分钟 × 60 秒 / 2.5 秒 = 720 条

drives 聚合后：1 条记录

压缩比：720:1

如果行程使用了 streaming：
  实时数据点可能更多（每秒数个），但 ideal_range 字段为 NULL
```

---

## 25. 设计总结

| 设计决策 | 原因 |
|----------|------|
| 行程创建时仅写 2 个字段（car_id + start_date） | 分离"行程开始"与"行程统计"，降低实时写入复杂度 |
| 4路子查询窗口函数聚合 | 一次扫描所有 positions 完成所有计算，避免多次 COUNT/AVG |
| 续航计算过滤 `ideal_range IS NOT NULL` | 区分 REST 采集（含续航）和 Streaming 采集（无续航），保证数据质量 |
| 海拔用 LAG 函数差值累加 | 逐点差值比首尾差值更准确（不受中途爬山后返回原高度的影响） |
| smallint 溢出保护（NULLIF → COALESCE 0） | 极端路线下防止数据库写入错误，用 0 标记数据超限 |
| 坡度修正效率公式 | 基于物理模型，消除地形因素，使不同路线间的效率对比有意义 |
| 效率因子从充电数据自动标定 | 每辆车的实际 kWh/km 因配置和使用习惯不同，充电数据是最精确的来源 |
| 验证失败后删除行程（不保留无效行程） | 防止数据库中出现大量 0km 行程污染统计 |
| nilify_all（不级联删除 positions/addresses） | 原始位置数据是最有价值的资产，行程可以重建，原始点不可再生 |
| GPX 导出包含 elevation（可选） | 兼容第三方平台，elevation 为 NULL 时不输出（而非输出 0，避免误导） |
| 离线 15 分钟超时强制关闭 | 平衡数据完整性与数据库状态清洁，防止永不关闭的僵尸行程 |
| 导入模式跳过地址查询 | 批量导入时减少外部 API 调用，由 Repair 服务事后补全 |

---

*本文档由 Claude Code 深度分析源码生成，覆盖 drives 表从设计到前端展示的完整技术链路。*  
*参考文件：`lib/teslamate/log/drive.ex`、`lib/teslamate/log.ex`、`lib/teslamate/vehicles/vehicle.ex`、`lib/teslamate_web/controllers/drive_controller.ex`、`lib/teslamate_web/templates/drive/gpx.xml.eex`、`lib/teslamate/mqtt/pubsub/vehicle_subscriber.ex`、`grafana/dashboards/drives.json`、`grafana/dashboards/trip.json`、`priv/repo/migrations/`*
