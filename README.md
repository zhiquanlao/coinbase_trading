# Coinbase BiN-TABL Trading Bot

A high-frequency trading system for Coinbase perpetual futures (BTC-PERP-INTX) that combines a deep learning mid-price movement predictor with a real-time Rust trading engine.

---

## Table of Contents / 目录

- [English](#english)
- [中文](#中文)

---

## English

### Overview

This project has two main components:

1. **`Coinbase_BiNTABL.ipynb`** — A Jupyter notebook (designed for Google Colab) that trains the BiN-TABL neural network model on Coinbase limit order book (LOB) data, then exports the trained model to ONNX format.
2. **`src/`** — A Rust trading engine that loads the ONNX model, connects to the Coinbase Advanced Trade WebSocket API in real time, runs inference on the live order book, and posts market orders accordingly.

---

### Model: BiN-TABL

The model is based on the paper:

> **"Data Normalization for Bilinear Structures in High-Frequency Financial Time-series"**
> Dat Thanh Tran, Juho Kanniainen, Moncef Gabbouj, Alexandros Iosifidis
> [arxiv.org/pdf/2003.00598](https://arxiv.org/pdf/2003.00598)

It is a classifier that predicts the next mid-price movement direction from the top-10 levels of a limit order book snapshot: **down (0)**, **stationary (1)**, or **up (2)**.

#### Architecture

```
Input: [batch, 40, T]   (40 LOB features × T time steps)
         │
    ┌────┴────────────────┐
    │    BiN Layer        │   Bilinear Normalization
    └────┬────────────────┘
         │
    ┌────┴────────────────┐
    │   BL Layer 1        │   Bilinear Layer (d1→d2, T→t2)
    │   + Dropout(0.1)    │
    └────┬────────────────┘
         │
    ┌────┴────────────────┐
    │   BL Layer 2        │   Bilinear Layer (d2→d3, t2→t3)
    │   + Dropout(0.1)    │
    └────┬────────────────┘
         │
    ┌────┴────────────────┐
    │   TABL Layer        │   Temporal Attention Bilinear Layer (d3→d4, t3→t4)
    └────┬────────────────┘
         │
    Softmax → [3]         (probability of down / stationary / up)
```

##### BiN (Bilinear Normalization)

Standard normalization schemes (Batch Norm, z-score) only operate along one dimension. BiN jointly normalizes the input along **both the temporal and feature dimensions**, which aligns naturally with the bilinear projections inside TABL layers.

For each input sample **X** ∈ ℝ^(D×T):

1. **Temporal normalization** — standardize each feature across time:
   ```
   Z₂ = (X − mean_t(X)) / std_t(X)
   X̃₂ = γ₂ ⊙ Z₂ + β₂       (γ₂, β₂ ∈ ℝ^D are learnable)
   ```

2. **Feature normalization** — standardize each time step across features:
   ```
   Z₁ = (X − mean_f(X)) / std_f(X)
   X̃₁ = γ₁ ⊙ Z₁ + β₁       (γ₁, β₁ ∈ ℝ^T are learnable)
   ```

3. **Weighted combination** with learnable scalars λ₁, λ₂ ≥ 0:
   ```
   X̃ = λ₁ · X̃₁ + λ₂ · X̃₂
   ```

##### BL (Bilinear Layer)

A two-sided linear projection followed by ReLU:
```
Y = ReLU(W₁ · X · W₂ + B)
```
where W₁ projects the feature dimension and W₂ projects the temporal dimension simultaneously.

##### TABL (Temporal Attention Bilinear Layer)

Extends BL with a self-attention mechanism over time:

1. Project features: `E = W₁ · X`
2. Compute temporal attention: `A = softmax(E · W_attn)`
3. Soft attention mixing: `X' = λ · X + (1−λ) · (X ⊙ A)`
4. Temporal projection: `Y = X' · W₂ + B`

The diagonal of W_attn is constrained to 1/T so it captures *relative* importance between time steps rather than absolute magnitudes.

---

### Project Files

#### Jupyter Notebook

| File | Description |
|------|-------------|
| `Coinbase_BiNTABL.ipynb` | Full training pipeline: data loading, model definition (BiN, BL, TABL layers), training loop with Optuna hyperparameter search, evaluation, and ONNX export. Designed to run on Google Colab with GPU. |

#### Rust Trading Engine (`src/`)

| File | Description |
|------|-------------|
| `main.rs` | Entry point. Initialises the ONNX session, subscribes to Coinbase WebSocket feeds, drives the main event loop, and calls `predict_price_movement()` to make trading decisions. Implements safety guards: funding-window avoidance, minimum time between trades, and a cumulative position size cap. |
| `coinbase_connector.rs` | WebSocket connection management. Subscribes to the `level2` and `user` channels on Coinbase Advanced Trade, authenticates with JWT, and forwards parsed messages to the main loop via an unbounded channel. |
| `order_posting.rs` | HTTP client for the Coinbase REST API. Handles JWT generation (ES256), posting market orders (fire-and-forget via `tokio::spawn`), and closing positions. JWT tokens are cached and refreshed automatically every ~110 s. |
| `orderbook.rs` | In-memory limit order book. Applies incremental `level2` updates (add/modify/delete), keeps bids sorted descending and asks ascending, and truncates to the top 15 levels. |
| `types.rs` | Serde data types for all Coinbase WebSocket message formats: `CoinbaseMessage`, `Level2Update`, `Trade`, `UserOrder`, `PerpetualPosition`, etc. |
| `order.rs` | Internal order and position tracking. `OrderManager` maps live orders by ID; `SelfPosition` tracks net position and average entry price using a running VWAP calculation. |
| `rest_snapshot.rs` | Fetches a REST order book snapshot via `GET /api/v3/brokerage/market/product_book` (used for optional book reconciliation). |

---

### Setup

#### 1. Prerequisites

- **Rust** (edition 2024, stable toolchain)
- **ONNX Runtime** shared library (`libonnxruntime.so`) compatible with [`onnxruntime` crate v0.0.14](https://github.com/nbigaouette/onnxruntime)
- **Python 3.10+** with PyTorch, ONNX, pandas, pyarrow, optuna (for training)

#### 2. API credentials

Copy `.env.example` to `.env` and fill in your Coinbase Advanced Trade API key:

```bash
cp .env.example .env
# edit .env
```

Then export the variables before running:

```bash
export COINBASE_KEY_NAME="organizations/<org-id>/apiKeys/<key-id>"
export COINBASE_KEY_SECRET="-----BEGIN EC PRIVATE KEY-----\n...\n-----END EC PRIVATE KEY-----\n"
```

> The `KEY_SECRET` value should have literal `\n` characters (two chars: backslash + n) in the variable, not actual newlines. The Rust code converts them automatically.

#### 3. Train the model (optional — a pre-trained ONNX model is included)

Open `Coinbase_BiNTABL.ipynb` in Google Colab (or locally with Jupyter), run all cells to train, then export the model to `src/model_patched.onnx`.

#### 4. Run the trading engine

```bash
cargo build --release
COINBASE_KEY_NAME="..." COINBASE_KEY_SECRET="..." cargo run --release
```

---

### Trading Logic

The bot trades `BTC-PERP-INTX` (Bitcoin perpetual on Coinbase International):

- Every 3 order-book updates, the latest 50 snapshots are fed to the ONNX model.
- If the model predicts **down** (label 0) with confidence > 50 % → post a **SELL** market order (0.0035 BTC, or close long).
- If the model predicts **up** (label 2) with confidence > 50 % → post a **BUY** market order (0.0035 BTC, or close short).
- Safety guards:
  - No new trades within 30 messages of the last trade.
  - No new flat-entry trades during the hourly funding window (±10 min around each hour).
  - Cumulative trade volume cap of 399 BTC; closes the position when reached.

---

### Input Feature Encoding

Each of the 50 order-book snapshots is encoded as a 40-dimensional vector:

```
[bid_price_1, log(bid_size_1), bid_price_2, log(bid_size_2), ..., bid_price_10, log(bid_size_10),
 ask_price_1, log(ask_size_1), ask_price_2, log(ask_size_2), ..., ask_price_10, log(ask_size_10)]
```

Sizes are log-transformed (with a small epsilon for stability) to compress the wide dynamic range of order quantities.

---

## 中文

### 概述

本项目包含两个主要部分：

1. **`Coinbase_BiNTABL.ipynb`** — 一个 Jupyter 笔记本（适用于 Google Colab），用于在 Coinbase 限价订单簿（LOB）数据上训练 BiN-TABL 神经网络模型，并将训练好的模型导出为 ONNX 格式。
2. **`src/`** — 一个 Rust 实时交易引擎，加载 ONNX 模型，连接 Coinbase Advanced Trade WebSocket API，对实时订单簿进行推理，并根据预测结果下达市价订单。

---

### 模型：BiN-TABL

该模型基于以下论文：

> **《面向高频金融时间序列双线性结构的数据归一化》**
> Dat Thanh Tran, Juho Kanniainen, Moncef Gabbouj, Alexandros Iosifidis
> [arxiv.org/pdf/2003.00598](https://arxiv.org/pdf/2003.00598)

模型是一个分类器，从订单簿快照的前10档数据预测下一时刻的中间价变动方向：**下跌（0）**、**平稳（1）** 或 **上涨（2）**。

#### 网络结构

```
输入: [batch, 40, T]   (40个LOB特征 × T个时间步)
         │
    ┌────┴────────────────┐
    │    BiN 层           │   双线性归一化
    └────┬────────────────┘
         │
    ┌────┴────────────────┐
    │   BL 层 1           │   双线性层 (特征维: d1→d2, 时间维: T→t2)
    │   + Dropout(0.1)    │
    └────┬────────────────┘
         │
    ┌────┴────────────────┐
    │   BL 层 2           │   双线性层 (d2→d3, t2→t3)
    │   + Dropout(0.1)    │
    └────┬────────────────┘
         │
    ┌────┴────────────────┐
    │   TABL 层           │   时序注意力双线性层 (d3→d4, t3→t4)
    └────┬────────────────┘
         │
    Softmax → [3]         (下跌 / 平稳 / 上涨 的概率)
```

##### BiN（双线性归一化）

标准归一化方法（批归一化、z-score）只沿一个维度操作。BiN 同时对输入的**时间维度**和**特征维度**进行归一化，与 TABL 层中的双线性投影天然契合。

对于每个输入样本 **X** ∈ ℝ^(D×T)：

1. **时间归一化** — 对每个特征跨时间步进行标准化：
   ```
   Z₂ = (X − mean_t(X)) / std_t(X)
   X̃₂ = γ₂ ⊙ Z₂ + β₂       (γ₂, β₂ ∈ ℝ^D，可学习参数)
   ```

2. **特征归一化** — 对每个时间步跨特征进行标准化：
   ```
   Z₁ = (X − mean_f(X)) / std_f(X)
   X̃₁ = γ₁ ⊙ Z₁ + β₁       (γ₁, β₁ ∈ ℝ^T，可学习参数)
   ```

3. **加权融合**（λ₁, λ₂ ≥ 0，可学习标量）：
   ```
   X̃ = λ₁ · X̃₁ + λ₂ · X̃₂
   ```

##### BL（双线性层）

两侧线性投影后接 ReLU 激活：
```
Y = ReLU(W₁ · X · W₂ + B)
```
W₁ 对特征维度做投影，W₂ 对时间维度做投影，两者同时作用于输入张量。

##### TABL（时序注意力双线性层）

在 BL 的基础上引入时序自注意力机制：

1. 特征投影：`E = W₁ · X`
2. 计算时序注意力权重：`A = softmax(E · W_attn)`
3. 软注意力混合：`X' = λ · X + (1−λ) · (X ⊙ A)`
4. 时序投影：`Y = X' · W₂ + B`

W_attn 的对角线被约束为 1/T，使其捕捉时间步之间的**相对**重要性而非绝对量级。

---

### 项目文件说明

#### Jupyter 笔记本

| 文件 | 描述 |
|------|------|
| `Coinbase_BiNTABL.ipynb` | 完整训练流程：数据加载、模型定义（BiN、BL、TABL 层）、基于 Optuna 的超参数搜索训练循环、模型评估，以及导出为 ONNX 格式。设计为在 Google Colab GPU 环境下运行。 |

#### Rust 交易引擎（`src/`）

| 文件 | 描述 |
|------|------|
| `main.rs` | 程序入口。初始化 ONNX 推理会话，订阅 Coinbase WebSocket 数据流，驱动主事件循环，调用 `predict_price_movement()` 进行交易决策。内置安全机制：资金费率窗口回避、最小交易间隔限制、累计仓位上限。 |
| `coinbase_connector.rs` | WebSocket 连接管理。订阅 Coinbase Advanced Trade 的 `level2`（订单簿）和 `user`（用户订单）频道，使用 JWT 完成鉴权，通过无界 channel 将解析后的消息转发给主循环。 |
| `order_posting.rs` | Coinbase REST API 的 HTTP 客户端。负责 JWT 生成（ES256 算法）、发送市价单（通过 `tokio::spawn` 异步非阻塞）以及平仓操作。JWT 令牌自动缓存并每约 110 秒刷新一次。 |
| `orderbook.rs` | 内存中的限价订单簿。应用增量 `level2` 更新（添加 / 修改 / 删除），买盘降序、卖盘升序排列，保留前 15 档数据。 |
| `types.rs` | 所有 Coinbase WebSocket 消息格式的 Serde 数据类型，包括 `CoinbaseMessage`、`Level2Update`、`Trade`、`UserOrder`、`PerpetualPosition` 等。 |
| `order.rs` | 内部订单与持仓追踪。`OrderManager` 按订单 ID 管理活跃订单；`SelfPosition` 使用运行 VWAP 计算追踪净仓位和平均持仓价格。 |
| `rest_snapshot.rs` | 通过 REST API（`GET /api/v3/brokerage/market/product_book`）获取订单簿快照，可用于订单簿数据校验。 |

---

### 环境配置

#### 1. 依赖项

- **Rust**（edition 2024，stable 工具链）
- **ONNX Runtime** 共享库（`libonnxruntime.so`），兼容 [`onnxruntime` crate v0.0.14](https://github.com/nbigaouette/onnxruntime)
- **Python 3.10+** 及 PyTorch、ONNX、pandas、pyarrow、optuna（用于训练）

#### 2. API 密钥配置

将 `.env.example` 复制为 `.env` 并填入你的 Coinbase Advanced Trade API 密钥：

```bash
cp .env.example .env
# 编辑 .env 文件
```

运行前导出环境变量：

```bash
export COINBASE_KEY_NAME="organizations/<org-id>/apiKeys/<key-id>"
export COINBASE_KEY_SECRET="-----BEGIN EC PRIVATE KEY-----\n...\n-----END EC PRIVATE KEY-----\n"
```

> `KEY_SECRET` 的值中换行应使用字面量 `\n`（反斜杠+n，两个字符），Rust 代码会自动转换为真实换行符。

#### 3. 训练模型（可选 — 项目已包含预训练 ONNX 模型）

在 Google Colab（或本地 Jupyter）中打开 `Coinbase_BiNTABL.ipynb`，运行所有单元格完成训练，然后将模型导出至 `src/model_patched.onnx`。

#### 4. 运行交易引擎

```bash
cargo build --release
COINBASE_KEY_NAME="..." COINBASE_KEY_SECRET="..." cargo run --release
```

---

### 交易逻辑

本机器人交易 `BTC-PERP-INTX`（Coinbase 国际站 BTC 永续合约）：

- 每 3 次订单簿更新，将最新 50 个快照输入 ONNX 模型进行推理。
- 若模型预测**下跌（标签 0）**且置信度 > 50% → 发送**卖出**市价单（0.0035 BTC，或平多仓）。
- 若模型预测**上涨（标签 2）**且置信度 > 50% → 发送**买入**市价单（0.0035 BTC，或平空仓）。
- 安全机制：
  - 上次交易后 30 条消息内不再下单。
  - 每小时整点前后 10 分钟的资金费率结算窗口内，若无持仓则不开新仓。
  - 累计交易量上限为 399 BTC，达到后自动平仓并停止交易。

---

### 输入特征编码

每个订单簿快照被编码为 40 维向量：

```
[买1价, log(买1量), 买2价, log(买2量), ..., 买10价, log(买10量),
 卖1价, log(卖1量), 卖2价, log(卖2量), ..., 卖10价, log(卖10量)]
```

成交量经过对数变换（加小量 epsilon 保证数值稳定），以压缩订单数量的宽泛动态范围。

---

### 免责声明 / Disclaimer

This project is for educational and research purposes only. It does not constitute financial advice. Algorithmic trading carries significant financial risk. Use at your own risk.

本项目仅供学习和研究使用，不构成任何投资建议。算法交易存在重大财务风险，请自行承担风险。
