# Doge Market Maker - Spot Trading System

生产级现货交易系统，专注于稳定性和性能。

## 系统架构
- **maker_spot**: 主要交易应用
- **packages**: 共享组件库
  - **connectors**: TurboConnector V2 (完整API客户端)
  - **exec**: IBE智能批量执行器
  - **monitoring**: 监控组件
  - **utils**: 工具函数

## 快速启动
```bash
cd maker_spot
python -m main
```

## 配置
- IBE_UTILIZATION: 资金利用率 (默认0.95)
- 其他环境变量参考 .env 文件

## 团队职责
- 维护现有生产架构
- 保持系统稳定性
- 优化性能表现