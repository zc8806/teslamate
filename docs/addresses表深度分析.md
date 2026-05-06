# addresses 表深度分析

> 覆盖范围：表设计 → 地理编码管道 → 缓存去重机制 → 写入时机 → 地址刷新 → 修复服务 → 前端展示 → Grafana 查询  
> 生成日期：2026-04-20

---

## 目录

1. [表定位与职责](#1-表定位与职责)
2. [完整字段设计](#2-完整字段设计)
3. [数据库索引与约束](#3-数据库索引与约束)
4. [Schema 演进历史](#4-schema-演进历史)
5. [地理编码管道：从坐标到地址](#5-地理编码管道从坐标到地址)
6. [OSM 去重缓存机制](#6-osm-去重缓存机制)
7. [精确的写入时机](#7-精确的写入时机)
8. [Locations 模块函数详解](#8-locations-模块函数详解)
9. [地址刷新：多语言切换](#9-地址刷新多语言切换)
10. [Repair 修复服务](#10-repair-修复服务)
11. [circuit-breaker 保护机制](#11-circuit-breaker-保护机制)
12. [与其他表的关联关系](#12-与其他表的关联关系)
13. [前端 UI 展示](#13-前端-ui-展示)
14. [Grafana 仪表盘查询](#14-grafana-仪表盘查询)
15. [完整数据流图](#15-完整数据流图)
16. [核心 SQL 查询分析](#16-核心-sql-查询分析)
17. [数据量估算](#17-数据量估算)
18. [隐私设计分析](#18-隐私设计分析)
19. [设计总结](#19-设计总结)

---

## 1. 表定位与职责

`addresses` 表是 TeslaMate 的**地理编码结果缓存表**，核心职责是：

> 将 GPS 坐标（纬度/经度）转化为人类可读的地址，并持久化缓存，避免重复查询外部 API。

### 1.1 在系统中的位置

```
positions（GPS 坐标）
     ↓ 行程结束时
Nominatim API（OpenStreetMap 逆向地理编码）
     ↓ 结果缓存
addresses（地址缓存表）
     ↓ 外键引用
drives.start_address_id
drives.end_address_id
charging_processes.address_id
```

### 1.2 "缓存表"的含义

`addresses` 不是实时数据表——它的每一行都来自对外部 OpenStreetMap API 的查询结果。设计目标：

| 目标 | 实现方式 |
|------|---------|
| 避免重复 API 调用 | `osm_id + osm_type` 联合唯一约束，同一地点只查一次 |
| 支持离线场景 | 地址已缓存后无需网络 |
| 支持语言切换 | `refresh_addresses()` 批量重新查询所有缓存地址 |
| 数据修复 | Repair 服务定期补全缺失地址 |

### 1.3 量级特点

```
positions       百万级/年  （每秒写入）
charges         十万级/年  （每5-20秒写入）
addresses       千级/年    （每次行程或充电写 0~2 条）
```

`addresses` 是量级最小的表之一，但每一行背后都有一次网络 HTTP 请求（或缓存命中）。

---

## 2. 完整字段设计

**Schema 文件：** `lib/teslamate/locations/address.ex`

### 2.1 主键与时间

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `id` | integer | PK，自增 | 主键，被 drives/charging_processes 外键引用 |
| `inserted_at` | utc_datetime_usec | NOT NULL | Ecto 自动维护的创建时间 |
| `updated_at` | utc_datetime_usec | NOT NULL | Ecto 自动维护的更新时间（刷新地址时更新） |

### 2.2 OSM 身份标识（去重键）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `osm_id` | bigint | NOT NULL（changeset），UNIQUE（联合） | OpenStreetMap 对象 ID，全球唯一标识一个 OSM 要素 |
| `osm_type` | text | NOT NULL（changeset），UNIQUE（联合） | OSM 对象类型：`node`（节点）/ `way`（路段）/ `relation`（关系）/ `unknown` |

> **联合唯一约束**：`UNIQUE(osm_id, osm_type)` 而非单独对 `osm_id` 唯一，原因是 OSM 中 node/way/relation 三种类型的 ID 空间相互独立，同一数字在不同类型下代表不同要素。

> **`osm_type = "unknown"` 的特殊含义**：当 GPS 坐标落在无法识别的区域（如海洋、无人区）时，Nominatim 返回错误，TeslaMate 创建一个 `osm_id=0, osm_type="unknown"` 的占位记录，避免重复查询失败的坐标。

### 2.3 地址展示字段

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `display_name` | string(512) | NOT NULL（changeset） | OSM 返回的完整格式化地址字符串（最长 512 字符） |
| `name` | string | NULL | 地点名称（商业名称、地标名、建筑物名），如 "星巴克" |
| `house_number` | string | NULL | 门牌号，如 "128" |
| `road` | string | NULL | 街道名称（含多种别名映射，见第 5 节） |

### 2.4 行政区划字段

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `neighbourhood` | string | NULL | 社区/街区/行政区（含多种别名映射） |
| `city` | string | NULL | 城市名称（含村镇、乡镇等别名） |
| `county` | string | NULL | 区县名称 |
| `postcode` | string | NULL | 邮政编码 |
| `state` | string | NULL | 省/州名称 |
| `state_district` | string | NULL | 省级行政区划（如中国的地级市） |
| `country` | string | NULL | 国家名称 |

### 2.5 地理坐标

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `latitude` | decimal | NOT NULL（changeset），read_after_write | OSM 返回的地点纬度（非查询坐标，是 OSM 要素的标准坐标） |
| `longitude` | decimal | NOT NULL（changeset），read_after_write | OSM 返回的地点经度 |

> **`read_after_write`**：写入后从数据库回读，保证 decimal 精度一致性（与 positions 表同理）。

> **与查询坐标的区别**：`latitude/longitude` 是 OSM 返回的**该地点的标准坐标**（如建筑物中心点），不是触发查询的 GPS 坐标。两者通常相差数米到数十米。

### 2.6 原始数据

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `raw` | map (jsonb) | NOT NULL（changeset） | OSM Nominatim API 的完整原始 JSON 响应，保留所有字段供未来分析 |

> **`raw` 字段的战略价值**：即使当前只解析了部分字段（road、city 等），完整原始响应已存储，未来增加新字段时无需重新调用 API，直接从 `raw` 中提取即可。

---

## 3. 数据库索引与约束

```sql
-- 1. OSM 身份联合唯一索引（核心去重机制）
-- 创建于迁移 20200120142602
CREATE UNIQUE INDEX addresses_osm_id_osm_type_index
  ON addresses (osm_id, osm_type);

-- 2. 地理空间索引（用于地理围栏关联查询）
-- 创建于迁移 20190925161034
CREATE INDEX addresses_ll_to_earth_index
  ON addresses USING GIST (ll_to_earth(latitude, longitude));

-- 3. 地理围栏外键索引
-- 创建于迁移 20190925182253（已废弃，见 Schema 演进）
CREATE INDEX addresses_geofence_id_index
  ON addresses (geofence_id);  -- 此外键后来被移除
```

### 3.1 唯一索引的实际效果

```
场景：用户每天上下班同一路线，起终点相同

第1次行程结束：
  → 查询 OSM，得到 osm_id=12345, osm_type="way"
  → addresses 表中无此记录 → INSERT
  → drives.start_address_id = 1

第2次行程结束（同一起点）：
  → 查询 OSM，得到 osm_id=12345, osm_type="way"
  → addresses 表中已存在 → 直接返回 id=1
  → drives.start_address_id = 1（复用）
  → 节省一次 API 调用
```

**一条 address 记录可被多个 drives/charging_processes 共同引用**，这正是缓存设计的核心优势。

---

## 4. Schema 演进历史

| 迁移版本 | 变更内容 | 设计背景 |
|----------|----------|----------|
| 20190415130006 | 初始建表，使用 `place_id`（Nominatim 专有 ID），`latitude/longitude` 为 float | MVP 阶段，使用 Nominatim 的内部 ID |
| 20190415130705 | drives 表从存储地址字符串改为引用 `addresses.id`（外键化） | 从非规范化迁移到规范化设计 |
| 20190415192200 | `charging_processes` 新增 `address_id` 外键 | 充电位置同样需要地址信息 |
| 20190925161034 | 新增地理空间索引 `ll_to_earth(latitude, longitude)` | 支持地理围栏关联查询 |
| 20190925182253 | 关系重组：地理围栏与地址的关联从 `geofences.address_id` 改为 `addresses.geofence_id` | 一个地点可有多个地址记录，一对多更合理 |
| 20200120142602 | **重大重构**：`place_id` → `osm_id + osm_type`，清空全部旧数据，重建索引 | Nominatim 的 `place_id` 不稳定（数据库重建后会变化），改用 OSM 原生 ID 更持久 |
| 20200410112005 | `address_id` 改为 integer（原为 bigint）；start/end_address_id 精度调整 | 性能优化，smallint → integer |

### 4.1 关键决策：place_id → osm_id + osm_type（2020-01）

这是 addresses 表历史上最重要的一次重构，且**清空了所有历史数据**（加上了重置序列）：

```sql
-- 迁移 20200120142602 的核心操作
DROP UNIQUE INDEX addresses_place_id_index;
ALTER TABLE addresses
  DROP COLUMN place_id,
  ADD COLUMN osm_id bigint,
  ADD COLUMN osm_type text;
CREATE UNIQUE INDEX addresses_osm_id_osm_type_index ON addresses (osm_id, osm_type);

-- 清空所有关联数据（因为旧 place_id 无法映射到新 osm_id）
UPDATE drives SET start_address_id = NULL, end_address_id = NULL;
UPDATE charging_processes SET address_id = NULL;
DELETE FROM addresses;
ALTER SEQUENCE addresses_id_seq RESTART;
```

**为什么清空数据？** Nominatim 的 `place_id` 是数据库内部自增 ID，不同 Nominatim 实例间不通用，且服务器数据更新后可能变化。OSM 原生的 `osm_id + osm_type` 是全球稳定标识符，只要 OSM 数据不删除该要素，ID 永远有效。

清空后由 Repair 服务自动为所有历史行程重新查询地址，用新格式填充。

---

## 5. 地理编码管道：从坐标到地址

**代码位置：** `lib/teslamate/locations/geocoder.ex`

### 5.1 外部 API：Nominatim（OpenStreetMap）

```
服务地址：https://nominatim.openstreetmap.org
协议：HTTPS REST
请求方式：GET /reverse
超时：30 秒
User-Agent：TeslaMate/{version}（OSM 政策要求标识来源）
```

### 5.2 逆向地理编码请求

```elixir
def reverse_lookup(lat, lon, lang \\ "en") do
  params = [
    format:        :jsonv2,      # 返回 JSON v2 格式
    addressdetails: 1,           # 包含地址分解字段
    extratags:     1,            # 包含扩展标签（营业时间等）
    namedetails:   1,            # 包含多语言名称
    zoom:          19,           # 精度级别：19 = 建筑物级别
    lat:           lat,
    lon:           lon
  ]
  # 请求头：Accept-Language: {lang}（控制返回语言）
  get("/reverse", query: params, headers: [{"Accept-Language", lang}])
end
```

**`zoom: 19` 的含义：**

Nominatim 的 zoom 参数控制返回的地址粒度：

| zoom 值 | 精度 | 示例返回 |
|---------|------|---------|
| 10 | 城市级 | 北京市 |
| 16 | 街道级 | 朝阳区建国路 |
| 18 | 门牌号级 | 建国路 93 号 |
| **19** | **建筑物级** | **世贸天阶购物中心** |

TeslaMate 使用最高精度 zoom=19，尽可能识别具体建筑物/地点名称。

### 5.3 OSM 响应 JSON 结构

```json
{
  "place_id": 294822415,
  "osm_type": "way",
  "osm_id": 123456789,
  "lat": "39.9042",
  "lon": "116.4074",
  "display_name": "天安门广场, 东城区, 北京市, 中国",
  "name": "天安门广场",
  "namedetails": {
    "name": "天安门广场",
    "name:en": "Tiananmen Square",
    "alt_name": "天安门"
  },
  "address": {
    "tourist_attraction": "天安门广场",
    "road": "长安街",
    "suburb": "天安门地区",
    "city_district": "东城区",
    "city": "北京市",
    "state": "北京市",
    "postcode": "100006",
    "country": "中国",
    "country_code": "cn"
  },
  "extratags": { ... },
  "raw": { ... (完整响应) }
}
```

### 5.4 地址字段别名映射系统

OSM 的 `address` 对象使用不同国家/地区的不同字段名。Geocoder 通过别名数组处理这种差异：

**道路（road）别名：**
```elixir
@road_aliases [
  "road", "footway", "street", "street_name", "residential",
  "path", "pedestrian", "road_reference", "road_reference_intl",
  "square", "place"
]
```

**社区（neighbourhood）别名：**
```elixir
@neighbourhood_aliases [
  "neighbourhood", "suburb", "city_district", "district", "quarter",
  "borough", "city_block", "residential", "commercial", "houses",
  "subdistrict", "subdivision", "ward"
]
```

**城市（city）别名：**
```elixir
@city_aliases ["city", "town", "township"] ++ @village_aliases ++ @municipality_aliases
# 村庄别名：["village", "municipality", "hamlet", "locality", "croft"]
# 行政单元别名：["municipality", "local_administrative_area", "subcounty"]
```

**字段提取逻辑（按优先级顺序取第一个非 nil 值）：**
```elixir
defp get_first(address, [key | aliases]) do
  with nil <- Map.get(address, key), do: get_first(address, aliases)
end
```

### 5.5 未知地址的处理

当坐标无法解析（如海洋、无地图区域）时：

```elixir
defp into_address(%{"error" => "Unable to geocode"} = raw) do
  {:ok, %{
    display_name: "Unknown",
    osm_type:     "unknown",
    osm_id:       0,
    latitude:     0.0,
    longitude:    0.0,
    raw:          raw
  }}
end
```

`osm_id=0, osm_type="unknown"` 的组合被存入数据库，**后续相同查询不会再次请求 API**——这是对"查询失败"情况的缓存。

### 5.6 批量地址详情查询（刷新时使用）

```elixir
def details(addresses, lang) when is_list(addresses) do
  # 构造 OSM 批量查询 ID 列表，如 "W123456,N789012,R345678"
  osm_ids = addresses
    |> Enum.reject(fn a -> a.osm_id == nil or a.osm_type in [nil, "unknown"] end)
    |> Enum.map(fn a ->
      "#{String.upcase(String.at(a.osm_type, 0))}#{a.osm_id}"
      # node → N123456, way → W123456, relation → R123456
    end)
    |> Enum.join(",")

  get("/lookup", query: [osm_ids: osm_ids, format: :jsonv2, addressdetails: 1, ...])
end
```

**批量查询**（`/lookup`）允许一次请求获取多个 OSM 对象的最新信息，用于语言切换时的地址刷新。

---

## 6. OSM 去重缓存机制

`find_address/1` 是整个缓存机制的核心函数：

```elixir
def find_address(%{latitude: lat, longitude: lng}) do
  # 步骤1：读取用户语言设置
  %GlobalSettings{language: lang} = Settings.get_global_settings!()

  # 步骤2：调用 Nominatim 逆向地理编码
  case Geocoder.reverse_lookup(lat, lng, lang) do
    {:ok, %{osm_id: id, osm_type: type} = attrs} ->

      # 步骤3：缓存查找（先查库，再决定是否写入）
      case Repo.get_by(Address, osm_id: id, osm_type: type) do
        %Address{} = address ->
          {:ok, address}    # 缓存命中，直接返回，不写库

        nil ->
          create_address(attrs)  # 缓存未命中，写入新记录
      end

    {:error, reason} ->
      {:error, reason}
  end
end
```

**缓存命中率分析：**

```
场景A：家↔公司通勤（高命中率）
  家的 osm_id 首次写入后，每次行程都命中缓存
  缓存命中率 ≈ 99%+

场景B：长途自驾（低命中率）
  每个新城市/新地点都是缓存未命中
  每次行程可能新增 2 条 address 记录

场景C：频繁在同区域充电
  充电站的 osm_id 固定，高命中率
```

**并发安全：**

若两个请求同时针对同一坐标调用 `find_address`，可能发生竞争：
1. 两者都查不到缓存
2. 两者都尝试 `create_address`
3. 第二个因唯一约束失败

Ecto 的 `unique_constraint` 会将数据库的 unique violation 翻译为 changeset 错误，调用方可以 fallback 到 `Repo.get_by`。

---

## 7. 精确的写入时机

addresses 表的写入发生在以下场景，均通过 `Locations.find_address()` 触发：

### 7.1 行程结束时（最主要来源）

```
shift_state 变为 "P"（停车）
        ↓
Log.close_drive(drive_id)
        ↓
查询 drives 的 start_position 和 end_position
        ↓
put_address(:start_address_id, start_pos)
  → Locations.find_address(start_pos)
  → 缓存未命中 → INSERT addresses
  → 返回 address.id
        ↓
put_address(:end_address_id, end_pos)
  → Locations.find_address(end_pos)
  → 可能命中缓存（如返回同一停车场）
        ↓
UPDATE drives SET start_address_id = ?, end_address_id = ?
```

**时序：** 地址查询发生在行程结束后，是**同步阻塞调用**（等待 Nominatim 响应，超时 30 秒）。

**可跳过：** `close_drive(id, lookup_address: false)` 选项可跳过地址查询（导入时使用），改由 Repair 服务事后补全。

### 7.2 充电开始时

```
检测到 charging_state = "Starting"/"Charging"
        ↓
Log.start_charging_process(car, position_attrs)
        ↓
Locations.find_address(position)
  → 查询充电桩的地址
  → INSERT 或 缓存命中
        ↓
INSERT charging_processes (address_id = ?)
```

**时序：** 充电**开始**时就查询地址，不等会话结束。

**原因：** 充电位置在会话开始时确定且不会变化，提前查询可以立即在 UI 上显示充电地点。

### 7.3 Repair 服务补全（异步）

```
驱动：每小时定时触发
目标：drives WHERE start_address_id IS NULL
      charging_processes WHERE address_id IS NULL

对每条记录：
  读取关联的 position.latitude/longitude
  调用 Locations.find_address(position)
  UPDATE 补充 address_id
```

### 7.4 不写入 addresses 的场景

| 场景 | 原因 |
|------|------|
| 车辆在线空闲 5 分钟写入 position | position 不关联地址，地址只在行程/充电级别关联 |
| 行程无效被删除（< 0.01 km） | 随 drive 删除，address 被 nilify（不删除） |
| 导入时设置 `lookup_address: false` | 跳过，由 Repair 事后补全 |

---

## 8. Locations 模块函数详解

**代码位置：** `lib/teslamate/locations.ex`

### 8.1 `find_address/1`（最核心）

```elixir
def find_address(%{latitude: lat, longitude: lng})
```

- **作用：** 将坐标转换为 address 记录（含缓存逻辑）
- **调用方：** Log.close_drive、Log.start_charging_process、Repair.get_address_id
- **返回：** `{:ok, %Address{}}` 或 `{:error, reason}`
- **网络依赖：** 是（调用 Nominatim），可能超时

### 8.2 `create_address/1`（内部写入）

```elixir
def create_address(attrs \\ %{})
```

- **作用：** 将 Geocoder 返回的 attrs map 写入 addresses 表
- **验证：** 通过 `Address.changeset` 验证必填字段
- **约束处理：** 若 `osm_id + osm_type` 已存在则报唯一约束错误

### 8.3 `update_address/2`（刷新时使用）

```elixir
def update_address(%Address{} = address, attrs)
```

- **作用：** 更新现有 address 记录的字段
- **典型场景：** 语言切换后更新 `display_name`、`city`、`country` 等本地化字段
- **注意：** 不更新 `osm_id`、`osm_type`、`latitude`、`longitude`（这些是稳定标识）

### 8.4 `refresh_addresses/1`（语言切换）

```elixir
def refresh_addresses(lang)
```

详见第 9 节。

### 8.5 `find_geofence/1`（配套函数，不写 addresses）

```elixir
def find_geofence(%{latitude: _, longitude: _} = point)
```

- 利用地理空间索引查找最近的地理围栏
- 在行程结束和充电开始时与 `find_address` 并行调用
- 结果写入 `drives.start/end_geofence_id` 和 `charging_processes.geofence_id`

---

## 9. 地址刷新：多语言切换

**代码位置：** `lib/teslamate/locations.ex`，函数 `refresh_addresses/1`

当用户在设置页面修改地址语言时（如从英语改为中文），所有历史地址需要重新获取对应语言的版本：

### 9.1 刷新流程

```
用户在设置页更改 language 字段
        ↓
SettingsLive 检测到 language 字段变化
        ↓
spawn_link 启动独立进程（不阻塞 UI）
  → assign(socket, refreshing_addresses?: true)
  → UI 显示 loading 状态
        ↓
Settings.update_global_settings(%{language: new_lang})
        ↓
（如果语言实际改变）Locations.refresh_addresses(new_lang)
        ↓
刷新完成 → assign(socket, refreshing_addresses?: false)
  → UI 移除 loading 状态
```

### 9.2 批量刷新算法

```elixir
def refresh_addresses(lang) do
  # 步骤1：取出全部 address 记录
  Address |> Repo.all()

  # 步骤2：每批 50 条处理
  |> Enum.chunk_every(50)
  |> Enum.with_index()
  |> Enum.each(fn {addresses, i} ->
    # 步骤3：批次间等待 1.5 秒（遵守 OSM API 速率限制）
    if i > 0, do: Process.sleep(1500)

    # 步骤4：批量查询 OSM /lookup 端点（50 条一次请求）
    {:ok, fresh_attrs} = Geocoder.details(addresses, lang)

    # 步骤5：合并新旧数据，逐条更新
    addresses
    |> merge_addresses(fresh_attrs)
    |> Enum.each(fn
      # 跳过未知地址
      {%Address{osm_type: "unknown"}, _attrs} -> :ignore

      # 正常更新：只更新本地化字段（不改 road/house_number 等结构字段）
      {%Address{} = address, attrs} when is_map(attrs) ->
        attrs = Map.take(attrs, [:city, :country, :county, :display_name,
                                  :neighbourhood, :state, :state_district])
        {:ok, _} = update_address(address, attrs)

      # 批量查询无结果（OSM 对象可能已删除）→ 回退到单条逆向查询
      {%Address{osm_id: id, osm_type: type} = address, nil} ->
        case Geocoder.reverse_lookup(address.latitude, address.longitude, lang) do
          {:ok, %{osm_id: ^id, osm_type: ^type} = attrs} ->
            # OSM ID 匹配，更新本地化字段
            update_address(address, Map.take(attrs, [:city, :country, ...]))
          {:ok, attrs} ->
            # OSM ID 不匹配（地图数据已改变），跳过
            Logger.warning("Address does not match! Skipping...")
        end
        Process.sleep(1500)  # 单条查询后额外等待
    end)
  end)
end
```

### 9.3 只更新本地化字段的原因

刷新时只更新以下字段：
```
city, country, county, display_name, neighbourhood, state, state_district
```

**不更新**：`road`、`house_number`、`name`、`postcode`、`raw`、`osm_id`、`osm_type`、`latitude`、`longitude`

**原因：** 门牌号、道路名等在不同语言中通常只有一种写法（或无翻译），强行覆盖可能引入错误数据。而城市、国家、行政区划在不同语言下有明确翻译（北京 ↔ Beijing ↔ Пекин），这些才是需要按语言切换的字段。

### 9.4 OSM API 速率限制遵守

Nominatim 官方使用政策要求：
- 每秒不超过 1 次请求
- 必须设置 User-Agent

TeslaMate 的合规实现：
- 批次间 `Process.sleep(1500)`（1.5 秒 = < 1 次/秒）
- User-Agent 设为 `TeslaMate/{version}`
- 每批 50 条使用 `/lookup` 批量接口，减少总请求数

---

## 10. Repair 修复服务

**代码位置：** `lib/teslamate/repair.ex`

### 10.1 触发机制

```elixir
def init(opts) do
  # 每小时触发一次（默认）
  :timer.send_interval(:timer.hours(1), self(), :repair)
  # 启动时立即执行一次
  :ok = trigger_run()
  {:ok, %State{limit: Keyword.get(opts, :limit, 5000)}}
end
```

- 启动时立即运行（处理 migration 后的历史数据）
- 之后每 **1 小时**自动运行
- 可通过 `Repair.trigger_run()` 手动触发（如导入完成后）

### 10.2 修复目标查询

```elixir
# 修复缺失地址的行程（取最新 5000 条）
from(d in Drive,
  join: sp in assoc(d, :start_position),
  join: ep in assoc(d, :end_position),
  where:
    (is_nil(d.start_address_id) or is_nil(d.end_address_id)) and
    (not is_nil(d.start_position_id) and not is_nil(d.end_position_id)),
  order_by: [desc: :id],  -- 优先处理最新记录
  preload: [start_position: sp, end_position: ep],
  limit: 5000
)

# 修复缺失地址的充电会话
from(c in ChargingProcess,
  join: p in assoc(c, :position),
  where: is_nil(c.address_id) and not is_nil(c.position_id),
  order_by: [desc: :id],
  preload: [position: p],
  limit: 5000
)
```

**`ORDER BY id DESC` 的含义**：优先修复最新的行程/充电记录——用户更关心近期数据的地址是否显示正确。

### 10.3 逐条修复逻辑

```elixir
defp repair([entity | rest]) do
  case entity do
    %Drive{} = drive ->
      drive |> Drive.changeset(%{
        start_address_id: get_address_id(drive.start_position),
        end_address_id:   get_address_id(drive.end_position)
      }) |> Repo.update()

    %ChargingProcess{} = charge ->
      charge |> ChargingProcess.changeset(%{
        address_id: get_address_id(charge.position)
      }) |> Repo.update()
  end

  repair(rest)  # 尾递归，逐条处理
end
```

每条修复之间由 `get_address_id/1` 内的 `Process.sleep(1500)` 隔开（1.5 秒），确保不超过 OSM API 速率限制。

---

## 11. circuit-breaker 保护机制

**代码位置：** `lib/teslamate/repair.ex`，函数 `get_address_id/1`

Repair 服务使用 `:fuse` 库实现熔断器（circuit-breaker），防止 OSM API 故障时无限重试：

```elixir
defp get_address_id(%Position{} = position) do
  case :fuse.ask(:addr_fuse, :sync) do
    :ok ->
      # 熔断器闭合：正常执行
      Process.sleep(1500)

      case Locations.find_address(position) do
        {:error, {:geocoding_failed, reason}} ->
          Logger.warning("Geocoding failed: #{reason}")
          nil  # 跳过，不触发熔断

        {:error, reason} ->
          :fuse.melt(:addr_fuse)  # 记录一次熔断事件
          Logger.warning("Address not found: #{inspect(reason)}")
          nil

        {:ok, %Address{id: id}} ->
          id
      end

    :blown ->
      # 熔断器断开：立即返回 nil，不发请求
      nil

    {:error, :not_found} ->
      # 首次使用：安装熔断器
      :fuse.install(:addr_fuse, {
        {:standard, 5, :timer.minutes(3)},   # 3分钟内5次失败 → 断开
        {:reset, :timer.minutes(15)}          # 15分钟后自动重置
      })
      get_address_id(position)  # 重试
  end
end
```

**熔断器参数解读：**

| 参数 | 值 | 含义 |
|------|-----|------|
| 策略 | `:standard` | 标准计数熔断 |
| 失败阈值 | 5 次 | 在观察窗口内失败 5 次触发断开 |
| 观察窗口 | 3 分钟 | 失败计数的统计时间窗口 |
| 自动重置 | 15 分钟 | 断开 15 分钟后自动恢复 |

**熔断的意义：** 若 OSM API 出现故障（如 5xx 错误、网络超时），修复服务不会死循环消耗资源，而是静默跳过，等 15 分钟后 API 恢复时自动继续修复。

---

## 12. 与其他表的关联关系

```
addresses
  ↑ (被引用，不拥有数据)
  ├── drives.start_address_id    FK，on_delete: nilify（行程删除时置 NULL）
  ├── drives.end_address_id      FK，on_delete: nilify
  └── charging_processes.address_id  FK，on_delete: nilify

addresses 不直接关联 positions（通过 drives/charging_processes 间接关联）
```

**`nilify` vs `delete_all` 的选择：**

删除行程时，`addresses` 记录**不会被删除**。原因：
1. 一条 address 记录可被多个 drives/charging_processes 共用
2. 地址数据来自外部 API，重新获取有成本
3. 历史地址数据本身有价值（如被 Grafana 的"去过哪些城市"分析引用）

---

## 13. 前端 UI 展示

### 13.1 行程仪表盘（CarLive.Summary）

行程结束后，在车辆卡片上显示的"上次行程"的起终点：

```elixir
# 行程信息来自 drives 表的 preload
drive = Repo.preload(drive, [:start_address, :end_address])

# 格式化地址显示逻辑（优先使用地理围栏名称）
display_address = fn geofence, address ->
  geofence.name ||
  address.name ||
  [address.road, address.house_number] |> Enum.reject(&is_nil/1) |> Enum.join(" ") ||
  address.city
end
```

### 13.2 设置页面 - 地址语言选择

```
Settings → 语言设置（Addresses 部分）
  → 下拉选择 language
  → 触发 refresh_addresses
  → 显示 loading 动画（refreshing_addresses? = true）
  → 完成后恢复正常（refreshing_addresses? = false）
```

**`addresses_migrated?` 检查：**

语言选择器只在所有行程和充电会话都已有 address_id 时才可用（`disabled: !@addresses_migrated?`）。否则提示用户等待 Repair 服务补全。

```elixir
defp addresses_migrated? do
  # 统计仍缺失地址的行程数 + 充电数
  # 若总和为 0 → 全部迁移完成 → 允许切换语言
  d + c == 0
end
```

### 13.3 地理围栏创建页面（GeoFenceLive.Form）

地理围栏表单使用 Leaflet Geocoder 插件进行地址搜索，这是**前端搜索**（不走 TeslaMate 后端），直接调用浏览器端的 Nominatim API。地理围栏保存后不存储地址信息，只存储坐标和半径。

---

## 14. Grafana 仪表盘查询

### 14.1 行程列表（drives.json）

行程列表面板的地址显示逻辑：

```sql
-- 优先显示地理围栏名，其次拼接 road + house_number + city
COALESCE(
  start_geofence.name,
  CONCAT_WS(', ',
    COALESCE(start_address.name,
             NULLIF(CONCAT_WS(' ', start_address.road, start_address.house_number), '')),
    start_address.city
  )
) AS start_address,

COALESCE(
  end_geofence.name,
  CONCAT_WS(', ',
    COALESCE(end_address.name,
             NULLIF(CONCAT_WS(' ', end_address.road, end_address.house_number), '')),
    end_address.city
  )
) AS end_address

FROM drives
LEFT JOIN addresses start_address ON start_address_id = start_address.id
LEFT JOIN addresses end_address   ON end_address_id   = end_address.id
LEFT JOIN geofences start_geofence ON start_geofence_id = start_geofence.id
LEFT JOIN geofences end_geofence   ON end_geofence_id   = end_geofence.id
```

**地址格式优先级：**
1. 地理围栏名（如"家"、"公司"）
2. `address.name`（如商业名称 "World Trade Center"）
3. `road + house_number`（如 "建国路 93 号"）
4. `city`（如 "上海市"）

### 14.2 访问地点统计（locations.json）

```sql
-- 统计访问的城市数、省份数、国家数
SELECT
  count(*) AS total_addresses,
  count(DISTINCT city) AS city_count,
  count(DISTINCT state) AS state_count,
  count(DISTINCT country) AS country_count
FROM addresses
WHERE id IN (
  SELECT start_address_id FROM drives WHERE car_id = $car_id AND $timeFilter
  UNION
  SELECT end_address_id   FROM drives WHERE car_id = $car_id AND $timeFilter
  UNION
  SELECT address_id FROM charging_processes WHERE car_id = $car_id AND $timeFilter
)
```

### 14.3 城市访问排行

```sql
SELECT city, count(*) AS visits
FROM addresses
WHERE city IS NOT NULL
  AND id IN (
    -- 同上的三路 UNION 子查询
  )
GROUP BY city
ORDER BY visits DESC
LIMIT 10
```

### 14.4 最近到访地点

```sql
WITH locations AS (
  SELECT address_id, geofence_id, start_date AS end_date
  FROM charging_processes WHERE car_id = $car_id AND $timeFilter
  UNION
  SELECT end_address_id, end_geofence_id, end_date
  FROM drives WHERE car_id = $car_id AND $timeFilter
)
SELECT
  max(l.end_date) AS "Date",
  COALESCE(g.name,
           array_to_string((string_to_array(a.display_name, ', '))[0:2], ', ')
  ) AS "Address",
  COALESCE(city, neighbourhood) AS "City"
FROM locations l
INNER JOIN addresses a ON l.address_id = a.id
LEFT JOIN geofences g ON l.geofence_id = g.id
GROUP BY a.id, g.id
ORDER BY max(l.end_date) DESC
LIMIT 10
```

### 14.5 地址搜索面板

```sql
SELECT
  CONCAT('new?lat=', latitude, '&lng=', longitude) AS path,
  COALESCE(name, CONCAT(road, ' ', house_number)) AS name,
  neighbourhood, city, state, country
FROM addresses
WHERE display_name ILIKE '%$address_filter%'
  AND id IN (-- 三路 UNION --)
```

---

## 15. 完整数据流图

```
┌──────────────────────────────────────────────────────────────────────┐
│              Nominatim API (OpenStreetMap)                           │
│  https://nominatim.openstreetmap.org/reverse                        │
│  GET ?lat=&lon=&zoom=19&addressdetails=1&format=jsonv2               │
└────────────────────────────┬─────────────────────────────────────────┘
                             │ HTTP GET（30s 超时）
                             ▼
                   Geocoder.reverse_lookup()
                             │
                   into_address()（别名映射解析）
                             │
                   ┌─────────▼──────────────────────────────┐
                   │      Locations.find_address()           │
                   │                                        │
                   │  Repo.get_by(Address, osm_id, osm_type) │
                   │     ↓ 命中                ↓ 未命中      │
                   │  直接返回             create_address()  │
                   │  (不写 DB)           INSERT addresses   │
                   └─────────────────────────────────────────┘
                             │
        ┌────────────────────┼──────────────────────┐
        │                    │                      │
        ▼                    ▼                      ▼
 Log.close_drive()  Log.start_charging_  Repair.get_address_id()
 (行程结束时)       process()（充电开始）  （每小时补全）
        │                    │                      │
        ▼                    ▼                      ▼
 drives.start_address_id  charging_processes     drives / charging_processes
 drives.end_address_id    .address_id            .address_id (补全)
        │
        │ ←── 语言切换时
        ▼
 Locations.refresh_addresses(lang)
   批量 /lookup → 更新 display_name/city/country 等本地化字段

        ↓
 Grafana 查询（LEFT JOIN addresses）
 LiveView 仪表盘显示行程起终点
 locations.json 城市统计
```

---

## 16. 核心 SQL 查询分析

### 16.1 缓存查找（最高频）

```sql
SELECT * FROM addresses
WHERE osm_id = $1 AND osm_type = $2
LIMIT 1
-- 利用唯一索引，O(1) 查找
```

### 16.2 地址写入（缓存未命中时）

```sql
INSERT INTO addresses (
  display_name, osm_id, osm_type, latitude, longitude,
  name, house_number, road, neighbourhood,
  city, county, postcode, state, state_district, country, raw,
  inserted_at, updated_at
) VALUES (...)
RETURNING latitude, longitude  -- read_after_writes
ON CONFLICT (osm_id, osm_type) DO NOTHING  -- 并发安全
```

### 16.3 修复服务查询目标

```sql
SELECT d.id, d.car_id, d.start_date,
       sp.id, sp.latitude, sp.longitude,
       ep.id, ep.latitude, ep.longitude
FROM drives d
JOIN positions sp ON sp.id = d.start_position_id
JOIN positions ep ON ep.id = d.end_position_id
WHERE (d.start_address_id IS NULL OR d.end_address_id IS NULL)
  AND d.start_position_id IS NOT NULL
  AND d.end_position_id IS NOT NULL
ORDER BY d.id DESC
LIMIT 5000
```

### 16.4 语言切换后批量更新

```sql
UPDATE addresses
SET display_name = $1, city = $2, country = $3, county = $4,
    neighbourhood = $5, state = $6, state_district = $7,
    updated_at = NOW()
WHERE id = $8
```

### 16.5 地址迁移完成检查

```sql
SELECT count() FROM drives
WHERE (start_address_id IS NULL OR end_address_id IS NULL)
  AND start_position_id IS NOT NULL AND end_position_id IS NOT NULL
UNION ALL
SELECT count() FROM charging_processes
WHERE address_id IS NULL AND position_id IS NOT NULL
```

---

## 17. 数据量估算

### 17.1 地址增长规律

addresses 表的增长取决于行驶的地理多样性，而非频率：

| 使用模式 | 年增地址数 | 说明 |
|----------|-----------|------|
| 固定通勤（家↔公司） | 2–5 条/年 | 缓存命中率极高，新地址极少 |
| 城市内多点活动 | 50–200 条/年 | 每去一个新地点产生 1–2 条 |
| 长途自驾（跨省） | 200–500 条/年 | 每个服务区、景点、酒店都是新地址 |
| 全国覆盖（网约车） | 1000–5000 条/年 | 不同街道持续产生新记录 |

### 17.2 存储空间

每条 address 记录约 **1–3 KB**（因 `raw` 字段存储完整 JSON，体积较大）：

| 规模 | 行数 | 存储 |
|------|------|------|
| 固定通勤 5 年 | ~25 条 | < 100 KB |
| 正常使用 5 年 | ~500 条 | ~1 MB |
| 长途自驾 5 年 | ~2500 条 | ~5 MB |

**`raw` 字段是主要存储消耗**：一条 Nominatim 响应 JSON 约 1–2 KB，是其他字段总和的 5–10 倍。

### 17.3 与其他表的引用关系

```
addresses.id 被引用次数（多对一）：
  drives.start_address_id  →  平均每个 address 被引用 N/A 次（取决于路线重复度）
  drives.end_address_id    →  同上
  charging_processes.address_id → 充电站反复使用同一 address

一条热点 address（如公司、家）可能被 300+ 条 drives 引用
一条冷门 address（如某次偶尔经过的地点）可能只被 1 条引用
```

---

## 18. 隐私设计分析

addresses 表存储的是精确到建筑物级别的地理位置信息，具有较强的隐私敏感性：

### 18.1 数据暴露范围

| 字段 | 隐私敏感度 | 说明 |
|------|-----------|------|
| `display_name` | **高** | 完整地址，可精确定位家/公司/常去场所 |
| `latitude/longitude` | **高** | 精确坐标 |
| `raw` | **高** | 完整 OSM 响应，含建筑物详细信息 |
| `city/state/country` | 低 | 城市级别，隐私性低 |
| `road/house_number` | **高** | 精确街道门牌 |
| `name` | **中** | 地点名称（如医院名） |

### 18.2 设计的隐私保护措施

1. **本地存储**：所有地址数据存储在用户自己的 PostgreSQL 实例，不上报 TeslaMate 服务器
2. **地理围栏替代**：在 UI 显示时优先使用用户自定义的地理围栏名称（"家"、"公司"），掩盖精确地址
3. **外键 nilify**：删除行程不删除地址，但也不强制保留——用户可以手动清空 addresses 表
4. **`raw` 字段的两面性**：完整保存原始响应便于未来提取新字段，但也是最大的隐私存储

### 18.3 未实现的隐私功能

TeslaMate 目前没有"地址模糊化"功能（如将家附近 500 米内的地址统一显示为"家附近"）。地理围栏是目前最接近此功能的机制——将精确地址替换为用户命名的区域。

---

## 19. 设计总结

| 设计决策 | 原因 |
|----------|------|
| 独立 addresses 表，不把地址字符串直接存 drives | 规范化设计：同一地点被多次引用时只存一份，支持统一更新（语言切换） |
| `osm_id + osm_type` 联合唯一（不用 Nominatim `place_id`） | OSM 原生 ID 跨实例稳定；place_id 是 Nominatim 内部 ID，不可移植 |
| `zoom=19` 建筑物级精度 | 用户关心去的是哪个具体地方，不只是街道 |
| 别名数组处理 road/city/neighbourhood | OSM 不同国家/地区字段命名不一致，别名系统兼容全球地图数据 |
| 存储完整 `raw` JSON | 未来扩展无需重查 API，当前未解析的字段可事后提取 |
| 语言切换只更新部分字段（不更新 road/house_number） | 地址结构字段无翻译意义；本地化字段（city/country）才需按语言更新 |
| Repair 服务每小时运行（而非实时） | 地址查询有外部 API 依赖，批次化处理更稳健；行程历史不要求实时更新 |
| circuit-breaker（5次/3分钟 → 断路15分钟） | 防止 OSM API 故障时修复服务耗尽资源；15分钟后自动恢复保证最终一致性 |
| `on_delete: nilify`（不级联删除 address） | 地址数据来自外部，获取有成本；一条地址可被多处引用，删行程不应破坏地址缓存 |
| Repair 处理最多 5000 条/次（limit） | 防止一次处理过多记录导致内存压力或 API 配额耗尽 |

---

*本文档由 Claude Code 深度分析源码生成，覆盖 addresses 表的完整技术链路。*  
*参考文件：`lib/teslamate/locations/address.ex`、`lib/teslamate/locations/geocoder.ex`、`lib/teslamate/locations.ex`、`lib/teslamate/repair.ex`、`lib/teslamate/log.ex`、`lib/teslamate_web/live/settings_live/index.ex`、`grafana/dashboards/drives.json`、`grafana/dashboards/locations.json`、`priv/repo/migrations/`*
