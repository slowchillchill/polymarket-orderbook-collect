# Polymarket 订单簿采集器

输入市场 slug、事件、系列或筛选类型，采集器会发现对应的资产，订阅公开订单簿，并按接收时间保存为 Parquet。运行无需钱包、GPU、Python 或独立数据库服务。

## 安装和使用

在 Linux 上安装 Rust 稳定版工具链、C/C++ 编译器、CMake、pkg-config 和系统 CA 证书。首次构建需要下载依赖。SQLite 随程序构建。

```bash
cargo build --release --locked
export PATH="$PWD/target/release:$PATH"
pm-collect --help
```

### 先预览，再录制

```bash
pm-collect preview series btc-updown-5m
pm-collect series btc-updown-5m --duration 10m --output ./data
pm-collect status ./data
pm-collect verify ./data
```

不指定时长时持续采集。按 Ctrl+C 或发送 SIGTERM 可正常收尾。运行时只读取已经发布的文件。

### 选择范围

| 命令 | 含义 |
|---|---|
| `pm-collect market MARKET_SLUG` | 录制一个市场的结果资产 |
| `pm-collect event EVENT_SLUG` | 展开事件下的子市场 |
| `pm-collect event EVENT_SLUG --market-type moneyline,totals` | 仅保留全场胜负与总分 |
| `pm-collect series eth-updown-5m` | 持续跟踪当前和下一场 |
| `pm-collect type nba-moneyline` | 自动发现 NBA 全场胜负盘口，默认从开赛前一小时开始 |
| `pm-collect tag weather` | 选择天气标签下的事件 |
| `pm-collect list types` | 查看预设 |
| `pm-collect preview run --config examples/multi-market.toml` | 预览多个条件合并后的目标 |
| `pm-collect run --config examples/crypto.toml` | 同时录制 BTC、ETH 短周期系列 |

同一个 slug 可能既是事件名又是市场名。请按目标明确选择 market 或 event。全站采集使用 `all --max-assets 数量`，实际订阅也受连接容量限制。全站目录分页可能需要较长时间，首版未验收全站吞吐。

### 导出与检查

```bash
pm-collect verify ./data --deep --market MARKET_SLUG
pm-collect export market MARKET_SLUG --data ./data --output ./sample
pm-collect index rebuild ./data
```

将 MARKET_SLUG 替换为实际市场名。导出默认使用 Parquet，加 `--jsonl` 可以输出 JSON Lines。日期按 UTC 解释，包含 `--from`，不包含 `--to`。重建索引只在索引缺失或损坏时执行，请先停止对该目录的采集。

行情从订阅时开始记录。程序无法下载已经错过的完整历史盘口。断线后，每个资产都要等新快照才能重新获得可靠基线。覆盖统计记录已知异常，无法证明平台从未漏发消息。

## 使用指南

- [配置说明](docs/configuration.md)和[市场筛选规则](docs/market-discovery.md)
- [网络设置](docs/network-and-proxy.md)（默认直连，可选 SOCKS5h 代理）
- [数据格式](docs/data-format.md)和[故障恢复](docs/recovery.md)
- [性能](docs/performance.md)和[验证记录](docs/acceptance.md)

## 开源许可证

本项目采用 [MIT 许可证](LICENSE)。
