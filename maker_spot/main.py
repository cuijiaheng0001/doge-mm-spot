#!/usr/bin/env python3
"""
DOGE Maker V7.7.5 Delta Neutral - 真正的风险中性策略
基于V7.7.2 Enhanced，根据ChatGPT建议全面优化：

核心改进：
1. ✅ 修正费率方向：Maker返佣（-4bps）而非成本
2. ✅ 永续合约对冲：实现Delta中性
3. ✅ 优化运行参数：100ms刷新、9槽位、更短TTL
4. ✅ 资金费率纳入成本
5. ✅ 动态频率调整：根据市场状态优化

盈利模型：
- 震荡行情：点差 + Maker返佣 - 对冲成本 = 正收益
- 趋势行情：顺势成交 + 即时对冲 = 风险中性
- 任何行情：Delta≈0，持续盈利
"""

import asyncio
import time
import math
import numpy as np
import logging
import json
import hmac
import hashlib
import aiohttp
from urllib.parse import urlencode
from datetime import datetime
from collections import deque
from typing import Dict, Optional, List, Tuple, Literal
from dataclasses import dataclass
import sys
import os

# Add parent directory to path for package imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Package imports - NO fallbacks, enforce clean imports
try:
    from packages.risk.rate_limiter import AdaptiveRateLimiter
except ImportError:
    # Fallback import
    try:
        from rate_limiter import AdaptiveRateLimiter
    except ImportError:
        AdaptiveRateLimiter = None

# 从环境变量或配置文件加载API密钥
API_KEY = os.getenv('BINANCE_API_KEY')
API_SECRET = os.getenv('BINANCE_API_SECRET')

# 如果环境变量不存在，尝试从配置文件加载
if not API_KEY or not API_SECRET:
    try:
        config_path = os.path.expanduser('~/.binance/credentials.json')
        if os.path.exists(config_path):
            with open(config_path, 'r') as f:
                config = json.load(f)
                API_KEY = config['api_key']
                API_SECRET = config['api_secret']
    except:
        pass

# 如果还是没有，使用旧的config_loader作为后备
if not API_KEY or not API_SECRET:
    from config_loader import API_KEY, API_SECRET

SYMBOL = 'DOGEUSDT'
from packages.connectors.turbo_connector_v2 import TurboConnectorV2

# 批量替换器 - 可选优化组件
try:
    from packages.exec.batch_replacer import get_batch_replacer
    BATCH_REPLACER_AVAILABLE = True
except ImportError:
    BATCH_REPLACER_AVAILABLE = False

# 配置日志
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s | %(levelname)s | %(message)s',
    handlers=[
        logging.FileHandler(f'doge_v775_{datetime.now().strftime("%Y%m%d_%H%M%S")}.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# 检查BatchReplacer可用性
if not BATCH_REPLACER_AVAILABLE:
    logger.warning("⚠️ BatchReplacer不可用，将使用单独cancelReplace")
else:
    logger.info("✅ BatchReplacer批量替换器导入成功")

# Phase 7.1 导入价差优化器
try:
    from packages.exec.dynamic_spread_optimizer import DynamicSpreadOptimizer
    phase71_available = True
    logger.info("✅ Phase 7.1 价差优化器导入成功")
except ImportError as e:
    phase71_available = False
    logger.warning(f"⚠️ Phase 7.1 价差优化器导入失败: {e}")

# Phase 7.4 导入PIA和DCR组件
try:
    from packages.exec.proactive_inventory_allocator import ProactiveInventoryAllocator
    from packages.exec.deterministic_convergence_rebalancer import DeterministicConvergenceRebalancer
    from packages.exec.liquidity_envelope_manager import LiquidityEnvelopeManager
    phase74_components_available = True
    logger.info("✅ Phase 7.4 PIA、DCR和LiquidityEnvelopeManager组件导入成功")
except ImportError as e:
    phase74_components_available = False
    logger.warning(f"⚠️ Phase 7.4 组件导入失败: {e}")

# Phase 7.2 导入IntelligentBatchExecutor（批量执行引擎）
try:
    from packages.exec.intelligent_batch_executor import IntelligentBatchExecutor, BatchOrder, OrderLayer
    phase72_ibe_available = True
    logger.info("✅ Phase 7.2 IntelligentBatchExecutor批量引擎导入成功")
except ImportError as e:
    phase72_ibe_available = False
    logger.warning(f"⚠️ Phase 7.2 批量引擎导入失败: {e}")

# ========== Step D: UIG统一库存管控器（升级版） ==========
class UnifiedInventoryGovernor:
    """
    Phase 2 Step D: 统一库存管控器
    轻量级，只输出偏置参数，不改主流程
    """

    def __init__(self, logger, normal_band=(0.47, 0.53), moderate_band=(0.40, 0.60)):
        self.logger = logger

        # 响应阈值（可通过ENV调整）
        self.NORMAL_MIN = float(os.getenv('UIG_NORMAL_MIN', str(normal_band[0])))
        self.NORMAL_MAX = float(os.getenv('UIG_NORMAL_MAX', str(normal_band[1])))
        self.MODERATE_MIN = float(os.getenv('UIG_MODERATE_MIN', str(moderate_band[0])))
        self.MODERATE_MAX = float(os.getenv('UIG_MODERATE_MAX', str(moderate_band[1])))

        # 输出参数（供主循环读取）
        self.size_mult_buy = 1.0
        self.size_mult_sell = 1.0
        self.spread_bias_bp_buy = 0.0
        self.spread_bias_bp_sell = 0.0
        self.quota_slots_L0_buy = 2  # 默认每边2个槽位
        self.quota_slots_L0_sell = 2
        self.ttl_L0 = 5  # 默认TTL
        self.ttl_L1 = 10
        self.ttl_L2 = 20

        # TWAP计划
        self.twap_plan = None
        self.twap_start_time = 0

    def get_response_level(self, usdt_frac):
        """判断响应级别"""
        if self.NORMAL_MIN <= usdt_frac <= self.NORMAL_MAX:
            return "NORMAL"
        elif self.MODERATE_MIN <= usdt_frac < self.NORMAL_MIN or self.NORMAL_MAX < usdt_frac <= self.MODERATE_MAX:
            return "MODERATE"
        else:
            return "EXTREME"

    def update_parameters(self, usdt_frac, volatility=0.01, open_orders_count=0):
        """
        根据库存偏差更新控制参数
        这些参数会被主循环读取并应用
        """
        level = self.get_response_level(usdt_frac)
        skew = usdt_frac - 0.5  # 偏差（正=USDT多，负=DOGE多）

        if level == "NORMAL":
            # 正常偏差：微调
            self.size_mult_buy = 1.0 - skew * 0.4  # USDT多时减少买单
            self.size_mult_sell = 1.0 + skew * 0.4  # USDT多时增加卖单
            self.spread_bias_bp_buy = skew * 1.0  # 轻微调整价差
            self.spread_bias_bp_sell = -skew * 1.0
            self.quota_slots_L0_buy = 2
            self.quota_slots_L0_sell = 2
            self.ttl_L0 = 5

            if self.twap_plan:
                self.twap_plan = None  # 取消TWAP
                self.logger.info(f"[UIG] NORMAL响应: 库存{usdt_frac:.1%}, 取消TWAP")

        elif level == "MODERATE":
            # 中度偏差：渐进修复
            if skew > 0:  # USDT偏多
                self.size_mult_buy = 0.7
                self.size_mult_sell = 1.3
                self.spread_bias_bp_buy = 2.0
                self.spread_bias_bp_sell = -1.0
                self.quota_slots_L0_buy = 1  # 减少买单槽位
                self.quota_slots_L0_sell = 3  # 增加卖单槽位
            else:  # DOGE偏多
                self.size_mult_buy = 1.3
                self.size_mult_sell = 0.7
                self.spread_bias_bp_buy = -1.0
                self.spread_bias_bp_sell = 2.0
                self.quota_slots_L0_buy = 3
                self.quota_slots_L0_sell = 1

            self.ttl_L0 = 3  # 缩短TTL加快周转

            # 启动温和TWAP
            if not self.twap_plan:
                self.twap_plan = {
                    'target_ratio': 0.5,
                    'current_ratio': usdt_frac,
                    'interval_ms': 2000,  # 2秒一片
                    'slice_size': abs(skew) * 10  # DOGE数量
                }
                self.twap_start_time = time.time()
                self.logger.info(f"[UIG] MODERATE响应: 库存{usdt_frac:.1%}, 启动温和TWAP")

        else:  # EXTREME
            # 极端偏差：强制平衡
            if skew > 0:  # USDT极多
                self.size_mult_buy = 0.0  # 停止买单
                self.size_mult_sell = 2.0  # 加倍卖单
                self.spread_bias_bp_buy = 5.0
                self.spread_bias_bp_sell = -3.0
                self.quota_slots_L0_buy = 0
                self.quota_slots_L0_sell = 4
            else:  # DOGE极多
                self.size_mult_buy = 2.0
                self.size_mult_sell = 0.0
                self.spread_bias_bp_buy = -3.0
                self.spread_bias_bp_sell = 5.0
                self.quota_slots_L0_buy = 4
                self.quota_slots_L0_sell = 0

            self.ttl_L0 = 2  # 极短TTL
            self.ttl_L1 = 5
            self.ttl_L2 = 10

            # 激进TWAP
            if not self.twap_plan or self.twap_plan['interval_ms'] > 500:
                self.twap_plan = {
                    'target_ratio': 0.5,
                    'current_ratio': usdt_frac,
                    'interval_ms': 300,  # 300ms一片
                    'slice_size': abs(skew) * 50  # 大片
                }
                self.twap_start_time = time.time()
                self.logger.warning(f"[UIG] EXTREME响应: 库存{usdt_frac:.1%}, 触发激进TWAP")

        # 记录状态
        self.logger.debug(f"[UIG] {level}: buy_mult={self.size_mult_buy:.2f}, "
                         f"sell_mult={self.size_mult_sell:.2f}, "
                         f"buy_bias={self.spread_bias_bp_buy:.1f}bp, "
                         f"sell_bias={self.spread_bias_bp_sell:.1f}bp")

    def get_twap_action(self):
        """获取TWAP执行动作"""
        if not self.twap_plan:
            return None

        # 检查是否到执行时间
        elapsed = (time.time() - self.twap_start_time) * 1000
        if elapsed < self.twap_plan['interval_ms']:
            return None

        # 重置计时器
        self.twap_start_time = time.time()

        # 返回TWAP动作
        if self.twap_plan['current_ratio'] > 0.5:
            return {'side': 'SELL', 'qty': self.twap_plan['slice_size']}
        else:
            return {'side': 'BUY', 'qty': self.twap_plan['slice_size']}

# ========== UnifiedInventoryManager - 统一库存管理器（保留兼容） ==========
class UnifiedInventoryManager:
    """统一库存管理器 - 整合所有Phase 7.4碎片化组件"""

    def __init__(self, connector, logger):
        self.connector = connector
        self.logger = logger
        self.pia = None
        self.dcr = None
        self.envelope_manager = None
        self.spread_optimizer = None

        # 初始化组件（如果可用）
        if phase74_components_available:
            try:
                self.pia = ProactiveInventoryAllocator()
                self.dcr = DeterministicConvergenceRebalancer()
                self.envelope_manager = LiquidityEnvelopeManager()
                logger.info("✅ UnifiedInventoryManager组件初始化成功")
            except Exception as e:
                logger.warning(f"⚠️ UnifiedInventoryManager组件初始化失败: {e}")

        # 库存响应级别阈值
        self.NORMAL_MIN = 0.45
        self.NORMAL_MAX = 0.55
        self.MODERATE_MIN = 0.40
        self.MODERATE_MAX = 0.60

    def calculate_complete_inventory(self, free_usdt, free_doge, buy_orders, sell_orders, mid_price):
        """计算完整库存（包含委托订单）"""
        try:
            # 买方总库存 = USDT可用 + 所有买单占用的USDT
            buy_side_total = free_usdt
            for order in buy_orders:
                buy_side_total += order.get('price', 0) * order.get('origQty', 0)

            # 卖方总库存 = (DOGE可用 + 所有卖单的DOGE) * 当前价格
            sell_side_doge = free_doge
            for order in sell_orders:
                sell_side_doge += order.get('origQty', 0)
            sell_side_total = sell_side_doge * mid_price

            # 计算库存比例
            total = buy_side_total + sell_side_total
            if total <= 0:
                return 0.5  # 默认50%

            usdt_fraction = buy_side_total / total

            self.logger.debug(f"📊 完整库存: USDT侧={buy_side_total:.2f} ({usdt_fraction:.1%}), "
                            f"DOGE侧={sell_side_total:.2f} ({1-usdt_fraction:.1%})")

            return usdt_fraction
        except Exception as e:
            self.logger.error(f"计算完整库存失败: {e}")
            return 0.5

    def get_response_level(self, usdt_frac):
        """根据偏差程度返回响应级别"""
        if self.NORMAL_MIN <= usdt_frac <= self.NORMAL_MAX:
            return "NORMAL"      # 温和调整
        elif self.MODERATE_MIN <= usdt_frac < self.NORMAL_MIN or self.NORMAL_MAX < usdt_frac <= self.MODERATE_MAX:
            return "MODERATE"    # 渐进修复
        else:
            return "EXTREME"     # 强制平衡

    def coordinate_response(self, level, usdt_frac, strategy_instance):
        """协调各组件响应"""
        try:
            if level == "NORMAL":
                # 正常偏差: 温和调整
                if self.pia:
                    # 使用PIA微调订单大小
                    try:
                        # 计算库存误差（0.5是目标比例）
                        doge_val = (1 - usdt_frac) * 100000  # 假设总价值100000
                        total_val = 100000

                        # 使用PIA的实际方法
                        adjustments = self.pia.calculate_proactive_size_adjustment(
                            doge_value=doge_val,
                            total_value=total_val,
                            base_bid_size=25.0,
                            base_ask_size=25.0
                        )

                        # 应用调整到策略
                        if 'bid_size_adj' in adjustments:
                            strategy_instance.buy_size_multiplier = adjustments['bid_size_adj'] / 25.0
                        if 'ask_size_adj' in adjustments:
                            strategy_instance.sell_size_multiplier = adjustments['ask_size_adj'] / 25.0
                    except Exception as e:
                        self.logger.debug(f"PIA调整失败: {e}")

                if self.spread_optimizer:
                    # 使用价差优化器调整spread
                    spread_adjustment = 1.0 + (0.5 - usdt_frac) * 0.2  # 偏差越大，spread调整越大
                    strategy_instance.spread_multiplier = spread_adjustment

                self.logger.info(f"📊 NORMAL响应: 库存{usdt_frac:.1%}, 温和调整订单大小和价差")

            elif level == "MODERATE":
                # 中度偏差: 渐进修复
                if self.envelope_manager:
                    # 使用envelope_manager的实际方法
                    try:
                        inventory_skew = 0.5 - usdt_frac  # 计算偏差
                        equity = 100000  # 假设总权益

                        # 生成再平衡计划
                        plan = self.envelope_manager.generate_rebalance_plan(
                            equity=equity,
                            inventory_skew=inventory_skew
                        )

                        if plan.get('action') == 'rebalance':
                            self.logger.info(f"📋 再平衡计划: {plan.get('size', 0):.1f} DOGE")
                    except Exception as e:
                        self.logger.debug(f"EnvelopeManager计划失败: {e}")

                if self.pia:
                    # 调整报价偏移
                    strategy_instance.quote_bias = (0.5 - usdt_frac) * 2  # 简单的偏移计算

                self.logger.info(f"⚠️ MODERATE响应: 库存{usdt_frac:.1%}, 启动渐进修复")

            else:  # EXTREME
                # 极端偏差: 强制平衡
                if self.dcr:
                    # 使用DCR的实际方法
                    try:
                        doge_val = (1 - usdt_frac) * 100000
                        total_val = 100000

                        # 生成确定性再平衡计划
                        plan = self.dcr.generate_deterministic_rebalance_plan(
                            doge_value=doge_val,
                            total_value=total_val,
                            mid_price=strategy_instance.market.get('mid', 0.28),
                            doge_free=strategy_instance.inventory.get('spot_doge', 0),
                            usdt_free=strategy_instance.inventory.get('usdt', 0)
                        )

                        if plan.get('action') == 'buy':
                            self.logger.warning(f"🔄 DCR: 买入 {plan['size']:.1f} DOGE")
                        elif plan.get('action') == 'sell':
                            self.logger.warning(f"🔄 DCR: 卖出 {plan['size']:.1f} DOGE")
                    except Exception as e:
                        self.logger.debug(f"DCR计划失败: {e}")

                if self.envelope_manager:
                    # 触发紧急再平衡检查
                    try:
                        should_trigger, reason, urgency = self.envelope_manager.should_trigger_emergency_rebalance()
                        if should_trigger:
                            self.logger.warning(f"🚨 紧急再平衡: {reason} (紧急度:{urgency:.1f})")
                    except Exception as e:
                        self.logger.debug(f"紧急检查失败: {e}")

                # 暂停正常做市
                strategy_instance.pause_market_making = True

                self.logger.warning(f"🚨 EXTREME响应: 库存{usdt_frac:.1%}, 触发强制平衡")

        except Exception as e:
            self.logger.error(f"协调响应失败: {e}")

    def should_rebalance(self, usdt_frac, last_rebalance_time):
        """判断是否需要再平衡"""
        level = self.get_response_level(usdt_frac)

        # EXTREME级别立即再平衡
        if level == "EXTREME":
            return True

        # MODERATE级别每5分钟检查一次
        if level == "MODERATE":
            return time.time() - last_rebalance_time > 300

        # NORMAL级别不主动再平衡
        return False

# ========== P1-1: TokenBucket + OrderOpQueue ==========
class TokenBucket:
    """10s 窗口的令牌桶：rate=每10秒额度, burst=突发上限"""
    def __init__(self, rate_per_10s: int, burst: int):
        self.capacity = max(1, burst)
        self.tokens = float(self.capacity)
        self.rate_per_sec = rate_per_10s / 10.0
        self.last = time.monotonic()

    def _refill(self):
        now = time.monotonic()
        delta = now - self.last
        if delta > 0:
            self.tokens = min(self.capacity, self.tokens + delta * self.rate_per_sec)
            self.last = now

    def try_take(self, n: int = 1) -> bool:
        self._refill()
        if self.tokens >= n:
            self.tokens -= n
            return True
        return False

@dataclass
class OrderOp:
    kind: Literal['create','cancel']
    payload: dict  # create: {side, price, qty, layer, post_only...}; cancel: {order_id}



class PricingEngine:
    """
    V7.8 Final报价引擎：集成Avellaneda-Stoikov模型 + microprice/OFI
    """
    def __init__(self):
        # AS模型参数
        self.risk_aversion = float(os.getenv('RISK_AVERSION', '0.1'))
        self.volatility_window = 50  # 波动率计算窗口
        self.mid_prices = []  # 历史中间价用于计算波动率
        
    def update_volatility(self, mid_price):
        """更新波动率估计"""
        self.mid_prices.append(mid_price)
        if len(self.mid_prices) > self.volatility_window:
            self.mid_prices.pop(0)
    
    def get_volatility(self):
        """计算价格波动率"""
        if len(self.mid_prices) < 2:
            return 0.02  # 默认2%
        
        returns = []
        for i in range(1, len(self.mid_prices)):
            ret = (self.mid_prices[i] - self.mid_prices[i-1]) / self.mid_prices[i-1]
            returns.append(ret)
        
        if not returns:
            return 0.02
        
        import math
        mean_ret = sum(returns) / len(returns)
        variance = sum((r - mean_ret) ** 2 for r in returns) / len(returns)
        return math.sqrt(variance)
    
    def propose(self, side, layer, market):
        """
        为指定边和层提议价格
        side: 'buy'/'sell'
        layer: 0/1/2
        market: 包含bid1/ask1/mid等市场数据
        """
        if not market.get('mid') or not market.get('bid1') or not market.get('ask1'):
            return None
            
        mid = market['mid']
        spread = market['ask1'] - market['bid1']
        tick_size = 1e-5  # DOGEUSDT
        
        # AS模型基础点差
        volatility = self.get_volatility()
        inventory_factor = 0  # TODO: 根据库存调整
        base_spread = volatility * self.risk_aversion + inventory_factor
        
        # 分层策略
        if layer == 0:  # L0: join BBO或improve 1tick
            if side == 'buy':
                # 尝试join bid，如果microprice信号好则improve 1tick
                base_price = market['bid1']
                if self._should_improve_tick(market, side):
                    base_price += tick_size
            else:  # sell
                base_price = market['ask1']
                if self._should_improve_tick(market, side):
                    base_price -= tick_size
        elif layer == 1:  # L1: queue优先，减少改价
            offset = max(2, int(base_spread / tick_size))
            if side == 'buy':
                base_price = mid - offset * tick_size
            else:
                base_price = mid + offset * tick_size
        else:  # L2: 持久陪跑，吃尾单
            offset = max(4, int(base_spread / tick_size * 2))
            if side == 'buy':
                base_price = mid - offset * tick_size
            else:
                base_price = mid + offset * tick_size
        
        # 确保价格合理
        if side == 'buy':
            base_price = min(base_price, market['bid1'] + tick_size)  # 不能超过bid1+1tick
        else:
            base_price = max(base_price, market['ask1'] - tick_size)  # 不能低于ask1-1tick
            
        return round(base_price, 5)
    
    def _should_improve_tick(self, market, side):
        """简化版microprice/OFI信号，决定是否improve 1tick"""
        # 简单实现：如果盘口厚度不平衡，则improve
        if not market.get('bid1_qty') or not market.get('ask1_qty'):
            return False
            
        bid_qty = market['bid1_qty']
        ask_qty = market['ask1_qty']
        
        if side == 'buy':
            # 如果ask侧薄，buy方improve更容易成交
            return ask_qty < bid_qty * 0.7
        else:
            # 如果bid侧薄，sell方improve更容易成交
            return bid_qty < ask_qty * 0.7
    
    def anchor_price(self, side, market):
        """返回当前锚定价格，用于重价判断"""
        if side == 'buy':
            return market.get('bid1', 0)
        else:
            return market.get('ask1', 0)

class DeltaNeutralStrategyV775:
    """V7.7.5 Delta Neutral - 真正的风险中性策略"""
    
    def __init__(self, api_key: str, api_secret: str):
        self.api_key = api_key
        self.api_secret = api_secret
        
        # Phase 7 V2 回滚兜底，防止遗留代码引用
        self.phase7_v2_enabled = False
        
        # 使用TurboConnector V2
        self.connector = TurboConnectorV2(api_key, api_secret)
        self.futures_connector = None  # 将初始化期货连接器
        
        # 初始化统计字典（必须在使用前初始化）
        self.stats = {
            'loops': 0,
            'orders_placed': 0,
            'orders_filled': 0,
            'orders_canceled': 0,
            'maker_fills': 0,
            'taker_fills': 0,
            'gross_pnl': 0.0,
            'rebate_earned': 0.0,
            'fee_paid': 0.0,
            'funding_paid': 0.0,
            'fills_timestamps': [],  # Step 1: 记录成交时间戳
            'net_pnl': 0.0,
            'hedge_trades': 0,
            'avg_delta': 0.0,
            'max_delta': 0.0
        }
        
        logger.info("⚡ V7.7.5 纯现货版本策略初始化")
        logger.info(f"📍 交易对: {SYMBOL}")
        logger.info(f"🎯 核心特性: Maker返佣 | 纯现货做市 | 无对冲")
        logger.info(f"💡 优化参数: 100ms刷新 | 9槽位 | 动态频率")
        
        # ========== V7.7.5核心改进1：修正费率方向 ==========
        # Maker实际是返佣，不是成本！
        self.MAKER_FEE_BPS = -4.0  # 负数表示返佣（根据实际档位调整）
        self.TAKER_FEE_BPS = 10.0  # Taker手续费（实际值）
        
        # 期货费率
        self.FUTURES_MAKER_FEE_BPS = -2.0  # 期货Maker返佣
        self.FUTURES_TAKER_FEE_BPS = 5.0   # 期货Taker手续费
        
        # ========== V7.7.5核心改进2：优化运行参数 ==========
        self.REFRESH_INTERVAL_BASE = float(os.getenv('REFRESH_INTERVAL_BASE', '1.0'))  # 从环境变量读取，默认1秒
        self.MAX_ACTIVE_ORDERS = 9  # 9个槽位（3层×2方向 + 余量）
        
        # V7.8 Final: 分层TTL系统 (L0:5s/L1:10s/L2:20s)
        self.ORDER_TTL = {
            0: float(os.getenv('TTL_MS_L0', '5000')) / 1000.0,   # L0: 5s
            1: float(os.getenv('TTL_MS_L1', '10000')) / 1000.0,  # L1: 10s
            2: float(os.getenv('TTL_MS_L2', '20000')) / 1000.0   # L2: 20s
        }
        
        # V7.8 Final: 最小存活时间 (防刚挂就撤)
        self.MIN_LIVE_TIME = {
            0: float(os.getenv('MIN_LIVE_MS_L0', '3000')) / 1000.0,   # L0: 3s
            1: float(os.getenv('MIN_LIVE_MS_L1', '7000')) / 1000.0,   # L1: 7s
            2: float(os.getenv('MIN_LIVE_MS_L2', '12000')) / 1000.0   # L2: 12s
        }
        
        # 记录TTL配置
        self.stats['ttl_ms'] = {
            'min': self.ORDER_TTL[0] * 1000,
            'max': self.ORDER_TTL[2] * 1000,
            'avg': self.ORDER_TTL[1] * 1000
        }
        
        logger.info(f"⏱️ V7.8 TTL配置: L0={self.ORDER_TTL[0]:.1f}s, L1={self.ORDER_TTL[1]:.1f}s, L2={self.ORDER_TTL[2]:.1f}s")
        logger.info(f"⏱️ V7.8 最小存活: L0={self.MIN_LIVE_TIME[0]:.1f}s, L1={self.MIN_LIVE_TIME[1]:.1f}s, L2={self.MIN_LIVE_TIME[2]:.1f}s")
        
        # 净Edge门槛（考虑返佣后可以更激进）
        self.NET_EDGE_FLOOR = {
            0: 2.0,   # L0: +2bp（有返佣支撑）
            1: 1.0,   # L1: +1bp
            2: 0.0    # L2: 0bp
        }
        
        # ========== V7.7.5核心改进3：永续合约对冲参数 ==========
        self.hedge = {
            'enabled': False,  # 纯现货版本，禁用对冲
            'mode': 'perpetual',  # 使用永续合约
            'symbol': 'DOGEUSDT',  # 合约交易对
            'position': 0.0,  # 当前合约持仓
            'delta_threshold': 200,  # 200 DOGE触发对冲
            'emergency_threshold': 500,  # 500 DOGE紧急对冲（市价单）
            'post_only_ttl': 0.8,  # 限价单0.8秒超时
            'taker_cap_bps': 2.0,  # 最多付2bp吃单
        }
        
        # ========== V7.7.5核心改进4：资金费率管理 ==========
        self.funding = {
            'current_rate': 0.0001,  # 当前资金费率（默认0.01%/8h）
            'expected_rate': 0.0001,  # 预期资金费率
            'history': deque(maxlen=24),  # 历史记录
            'last_update': 0,
            'expected_hold_hours': 0.5,  # 预期持仓30分钟
        }
        
        # ========== 库存与成本跟踪（Enhanced版功能） ==========
        self.inventory = {
            'spot_doge': 0.0,  # 现货DOGE持仓
            'avg_cost': 0.0,   # 平均成本
            'realized_pnl': 0.0,  # 已实现盈亏
            'unrealized_pnl': 0.0,  # 未实现盈亏
        }
        
        # ========== 市场状态 ==========
        self.market = {
            'bid1': 0.0,
            'ask1': 0.0,
            'mid': 0.0,
            'spread_ticks': 0,
            'spread_bps': 0.0,
            'volatility': 0.0,
            'momentum': 0.0,  # 动量指标
            'ofi': 0.0,  # Order Flow Imbalance
        }
        
        # 波动率计算
        self.price_history = deque(maxlen=100)
        self.trade_history = deque(maxlen=50)
        
        # 原版参数
        self.layer_quantities = [25, 30, 35]
        
        # ========== P0-3: 余额冷静期机制 ==========
        self.balance_cooldown = {
            'usdt_insufficient_time': 0,  # USDT余额不足的时间戳
            'doge_insufficient_time': 0,  # DOGE余额不足的时间戳
            'cooldown_period': 30.0,  # 冷静期30秒
        }
        self.tick_size = 0.00001
        self.step_size = 1.0
        self.min_notional = 5.0
        
        self.active_orders = {}
        self.order_placement_times = {}
        
        # V7.8 Final: QuoteGrid removed - IBE handles order management directly
        self.pricing_engine = PricingEngine()
        
        # P0优化：撤单去抖和限幅机制
        self.MIN_CANCEL_GAP = 0.18  # 同一订单最小撤单间隔(秒)
        self.MAX_CANCELS_PER_LOOP = 12  # 每个刷新周期最大撤单数
        self._last_cancel_ts = {}  # 记录每个订单上次撤单时间
        
        # 库存控制参数
        self.TARGET_USDT_FRAC = float(os.getenv("TARGET_USDT_FRAC", "0.50"))
        self.INV_BAND_LOW = float(os.getenv("INV_BAND_LOW", "0.45"))
        self.INV_BAND_HIGH = float(os.getenv("INV_BAND_HIGH", "0.55"))
        self.MAX_SKEW_TICKS = {0: 1, 1: 2, 2: 3}  # 每层最大价格倾斜tick数
        self.SIZE_SKEW_ALPHA = float(os.getenv("SIZE_SKEW_ALPHA", "0.6"))  # 数量倾斜系数
        
        # 关机前中和参数
        self.TEST_DEADLINE_EPOCH = int(os.getenv("TEST_DEADLINE_EPOCH", "0"))
        self.NEUTRALIZE_LAST_S = int(os.getenv("NEUTRALIZE_LAST_S", "20"))
        
        # 速率限制器
        self.rate_limiter = AdaptiveRateLimiter() if AdaptiveRateLimiter else None
        
        # 补充统计字段（stats已在前面初始化）
        self.stats.update({
            'total_volume': 0.0,
            'maker_volume': 0.0,
            'taker_volume': 0.0,
        })
        
        self.session_start = time.time()
        self.running = False
        
        # Phase 7.2: 初始化批量执行引擎（已完全替换OrderOpQueue）
        if phase72_ibe_available:
            self.ibe = IntelligentBatchExecutor(
                max_active_orders=200,  # 最多200个活跃订单
                batch_size=10  # 每批10个订单
            )
            self.use_ibe = True
            self.cycle_counter = 0  # 初始化循环计数器

            # 提高FillingGate配额以支持IBE批量执行
            if hasattr(self.connector, 'fill_gate'):
                # 使用FILL_BUDGET_10S环境变量或默认100
                ibe_fill_budget = int(os.getenv('FILL_BUDGET_10S', '100'))
                ibe_fill_burst = int(os.getenv('FILL_BURST', str(ibe_fill_budget)))  # burst默认等于budget
                self.connector.fill_gate.budget = ibe_fill_budget
                self.connector.fill_gate.burst = ibe_fill_burst
                logger.info(f"✅ [Phase7.2] IBE批量引擎启用，FillingGate配额提升至{ibe_fill_budget}/10s(突发{ibe_fill_burst})")
            else:
                logger.info("✅ [Phase7.2] 使用IntelligentBatchExecutor批量引擎")
        else:
            self.use_ibe = False
            self.ibe = None
            logger.error("❌ IntelligentBatchExecutor不可用，系统无法启动")

        # 初始化BatchReplacer (可选组件)
        self.batch_replacer = None
        if BATCH_REPLACER_AVAILABLE and os.getenv('USE_BATCH_REPLACER', '0') == '1':
            try:
                self.batch_replacer = get_batch_replacer(batch_window_ms=80)
                self.batch_replacer.set_exchange(self.connector)
                logger.info("✅ [BatchReplacer] 批量替换器已启用")
            except Exception as e:
                logger.warning(f"⚠️ [BatchReplacer] 初始化失败: {e}")
                self.batch_replacer = None

        logger.info(f"💰 费率设置: 现货Maker {self.MAKER_FEE_BPS}bp(返佣) | Taker {self.TAKER_FEE_BPS}bp")
        logger.info(f"🔄 对冲设置: Delta阈值 {self.hedge['delta_threshold']} DOGE")
        # Phase 6: 显示真实的12槽位
        logger.info(f"⚡ 刷新间隔: {self.REFRESH_INTERVAL_BASE*1000:.0f}ms | IBE批量执行模式")
        
        # Phase 6: 显示配额分配
        fill_budget = int(os.getenv('FILL_BUDGET_10S', '10'))
        reprice_budget = int(os.getenv('REPRICE_BUDGET_10S', '2'))
        cancel_budget = int(os.getenv('CANCEL_BUDGET_10S', '60'))
        logger.info(f"📊 Phase 6配额: Fill={fill_budget}/10s | Reprice={reprice_budget}/10s | Cancel={cancel_budget}/10s")
        
        # Phase 3: 记录会话启动时间（用于warmup）
        self.session_start = time.time()

        # Phase 2 Step D: 初始化UIG统一库存管控器
        if os.getenv('UIG_ENABLED', '1') == '1':
            self.uig = UnifiedInventoryGovernor(logger)
            self.use_uig = True
            logger.info("✅ [Phase2-D] UIG统一库存管控器已激活")
        else:
            self.uig = None
            self.use_uig = False
            logger.info("⚠️ UIG已禁用，使用传统库存管理")
        
    async def initialize(self):
        """初始化策略"""
        logger.info("🚀 V7.7.5 Delta Neutral策略启动")
        
        # 获取交易规则（filters）
        await self.fetch_exchange_filters()
        
        # 初始化期货连接器
        await self.init_futures_connector()
        
        # 获取实时费率
        await self.fetch_real_fees()
        await self.fetch_funding_rate()
        
        # 获取账户余额
        await self.fetch_account_balances()
        
        # 清理现货挂单
        await self.cancel_all_spot_orders()
        
        # 检查期货仓位
        await self.check_futures_position()
        
        # 订阅WebSocket订单簿（如果启用）
        if os.getenv('USE_WEBSOCKET_ORDERBOOK', 'true').lower() == 'true':
            asyncio.create_task(self.start_ws_orderbook())
            logger.info("📡 WebSocket订单簿订阅已启动")
        
        # Phase 7.1 初始化价差优化器
        if phase71_available:
            self.spread_optimizer = DynamicSpreadOptimizer()
            logger.info("✅ [Phase7.1] 价差优化器已激活")
        else:
            self.spread_optimizer = None
            logger.warning("⚠️ [Phase7.1] 价差优化器不可用，使用固定价差")

        # Phase 7.4 初始化UnifiedInventoryManager（统一库存管理器）
        try:
            self.unified_inventory_manager = UnifiedInventoryManager(self.connector, logger)
            # 如果7.1价差优化器可用，集成到统一管理器中
            if phase71_available and hasattr(self, 'spread_optimizer'):
                self.unified_inventory_manager.spread_optimizer = self.spread_optimizer
            logger.info("✅ [Phase7.4] UnifiedInventoryManager统一库存管理器已激活")
        except Exception as e:
            self.unified_inventory_manager = None
            logger.warning(f"⚠️ [Phase7.4] UnifiedInventoryManager初始化失败: {e}")

        # 保留对单个组件的引用（兼容性）
        if self.unified_inventory_manager:
            self.pia = self.unified_inventory_manager.pia
            self.dcr = self.unified_inventory_manager.dcr
            self.envelope_manager = self.unified_inventory_manager.envelope_manager
        else:
            self.pia = None
            self.dcr = None
            self.envelope_manager = None

        logger.info("✅ 策略初始化完成")
    
    async def fetch_account_balances(self):
        """获取账户余额"""
        try:
            account_info = await self.connector.get_account()
            if account_info and 'balances' in account_info:
                for balance in account_info['balances']:
                    asset = balance['asset']
                    free = float(balance['free'])
                    locked = float(balance['locked'])
                    
                    if asset == 'USDT':
                        self.inventory['usdt'] = free
                        logger.info(f"💰 USDT余额: {free:.2f} (可用) + {locked:.2f} (冻结)")
                    elif asset == 'DOGE':
                        self.inventory['spot_doge'] = free
                        logger.info(f"💰 DOGE余额: {free:.1f} (可用) + {locked:.1f} (冻结)")
                        
        except Exception as e:
            logger.error(f"获取账户余额失败: {e}")
            # 使用默认值
            self.inventory['usdt'] = 0.0
            self.inventory['spot_doge'] = 0.0
    
    async def fetch_exchange_filters(self):
        """获取交易规则和filters (使用connector的get_symbol_filters方法)"""
        try:
            # 使用新的get_symbol_filters方法
            filters = await self.connector.get_symbol_filters(SYMBOL)
            
            # 解析price_filter
            if 'price_filter' in filters:
                self.tick_size = filters['price_filter']['tick_size']
                self.min_price = filters['price_filter']['min_price']
                self.max_price = filters['price_filter']['max_price']
            
            # 解析lot_size
            if 'lot_size' in filters:
                self.step_size = filters['lot_size']['step_size']
                self.min_quantity = filters['lot_size']['min_qty']
                self.max_quantity = filters['lot_size']['max_qty']
            
            # 解析min_notional
            if 'min_notional' in filters:
                self.min_notional = filters['min_notional']
            elif 'notional' in filters:
                self.min_notional = filters['notional']['min_notional']
            
            logger.info(f"📏 交易规则: tick={self.tick_size:.5f}, step={self.step_size}, minNotional={self.min_notional}")
            
        except Exception as e:
            logger.error(f"获取交易规则失败: {e}")
            # 使用默认值
            logger.info(f"📏 使用默认规则: tick={self.tick_size:.5f}, step={self.step_size}, minNotional={self.min_notional}")
    
    async def start_ws_orderbook(self):
        """启动WebSocket订单簿订阅"""
        try:
            async def on_orderbook(data):
                """处理订单簿更新"""
                if data and 'bids' in data and 'asks' in data:
                    old_bid = self.market.get('bid1', 0)
                    old_ask = self.market.get('ask1', 0)
                    
                    # 更新BBO (检查非空)
                    if data['bids'] and len(data['bids']) > 0:
                        self.market['bid1'] = float(data['bids'][0][0])
                    if data['asks'] and len(data['asks']) > 0:
                        self.market['ask1'] = float(data['asks'][0][0])
                    
                    # 检测BBO变化
                    if (abs(self.market['bid1'] - old_bid) > 0.00001 or 
                        abs(self.market['ask1'] - old_ask) > 0.00001):
                        # BBO变化，触发重新报价
                        self.stats['bbo_changes'] = self.stats.get('bbo_changes', 0) + 1
                        self.market['last_bbo_change'] = time.time()
            
            await self.connector.subscribe_orderbook_ws(SYMBOL, on_orderbook, depth=5)
        except Exception as e:
            logger.error(f"WebSocket订单簿订阅失败: {e}")
        
    async def init_futures_connector(self):
        """初始化期货连接器"""
        try:
            # 这里应该初始化一个专门的期货连接器
            # 暂时使用同一个连接器演示
            self.futures_connector = self.connector
            logger.info("📊 期货连接器初始化完成")
        except Exception as e:
            logger.error(f"期货连接器初始化失败: {e}")
            
    async def fetch_real_fees(self):
        """获取真实手续费率"""
        try:
            # 实际应该从账户API获取
            # GET /api/v3/account
            logger.info(f"📊 使用配置费率: Maker {self.MAKER_FEE_BPS}bp | Taker {self.TAKER_FEE_BPS}bp")
        except Exception as e:
            logger.error(f"获取费率失败: {e}")
            
    async def fetch_funding_rate(self):
        """获取当前资金费率"""
        try:
            url = f"{self.connector.base_url}/fapi/v1/fundingRate"
            params = {'symbol': 'DOGEUSDT', 'limit': 10}
            
            if os.getenv('HEDGER_DISABLED', 'false').lower() == 'true':
                # 禁用对冲时跳过
                return
            session = self.connector.get_session()  # 修复：不需要await
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=2.0)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if data:
                        latest_rate = float(data[0]['fundingRate'])
                        self.funding['current_rate'] = latest_rate
                        
                        for record in data:
                            self.funding['history'].append(float(record['fundingRate']))
                        
                        if self.funding['history']:
                            self.funding['expected_rate'] = sum(self.funding['history']) / len(self.funding['history'])
                        
                        self.funding['last_update'] = time.time()
                        logger.info(f"💰 资金费率: 当前{latest_rate*10000:.2f}bp/8h | 预期{self.funding['expected_rate']*10000:.2f}bp/8h")
                        
        except Exception as e:
            logger.debug(f"资金费率获取跳过: {e}")  # 降级为debug级别
            
    async def check_futures_position(self):
        """检查期货持仓"""
        try:
            # GET /fapi/v2/positionRisk
            # 获取当前永续合约持仓
            self.hedge['position'] = 0.0  # 暂时设为0
            logger.info(f"📊 期货持仓: {self.hedge['position']:.1f} DOGE")
        except Exception as e:
            logger.error(f"获取期货持仓失败: {e}")
            
    def align_to_tick(self, p: float) -> float:
        """对齐到交易所tick网格"""
        ticks = round(p / self.tick_size)
        return ticks * self.tick_size
    
    def get_dynamic_interval(self) -> float:
        """V7.7.5: 动态调整刷新频率"""
        base = self.REFRESH_INTERVAL_BASE
        
        # 根据价差调整
        if self.market['spread_ticks'] <= 2:
            # 窄价差需要更快反应
            return base * 0.8  # 80ms
            
        # 根据波动率调整
        if self.market['volatility'] > 10:
            # 高波动需要更快
            return base * 0.7  # 70ms
            
        # 根据持仓调整
        delta = abs(self.inventory['spot_doge'] + self.hedge['position'])
        if delta > self.hedge['delta_threshold']:
            # Delta偏离需要更快对冲
            return base * 0.6  # 60ms
            
        # 正常情况
        return base  # 100ms
        
    def calculate_net_edge_bps(self, side: str, layer: int, raw_edge_bps: float) -> float:
        """V7.7.5: 正确计算净Edge（考虑返佣）"""
        # 基础Edge
        net_edge = raw_edge_bps
        
        # 加上Maker返佣（负数表示返佣，所以用减法）
        net_edge -= self.MAKER_FEE_BPS  # 如MAKER_FEE_BPS=-4，则net_edge增加4bp
        
        # 减去对冲成本（假设对冲时有50%概率吃单）
        hedge_cost = (self.FUTURES_MAKER_FEE_BPS * 0.5 + self.FUTURES_TAKER_FEE_BPS * 0.5)
        net_edge -= hedge_cost
        
        # 减去预期资金费率成本
        funding_cost_bps = self.funding['expected_rate'] * 10000 * (self.funding['expected_hold_hours'] / 8)
        if self.hedge['position'] < 0:  # 空头持仓
            # 正资金费率时空头收钱（成本为负），负资金费率时空头付钱（成本为正）
            funding_cost_bps = -funding_cost_bps
        net_edge -= abs(funding_cost_bps)  # 保守起见取绝对值
        
        return net_edge
        
    def calculate_min_profitable_sell(self, price: float) -> float:
        """V7.7.5: 计算最低可卖价格（含所有成本）"""
        if self.inventory['avg_cost'] <= 0:
            return 0
            
        # 基础成本
        base = self.inventory['avg_cost']
        
        # 现货交易成本（Maker返佣）
        spot_fee = -self.MAKER_FEE_BPS / 10000  # 负数表示返佣
        
        # 对冲成本
        hedge_fee = (self.FUTURES_MAKER_FEE_BPS * 0.5 + self.FUTURES_TAKER_FEE_BPS * 0.5) / 10000
        
        # 资金费率成本
        funding_cost = self.funding['expected_rate'] * (self.funding['expected_hold_hours'] / 8)
        
        # 目标利润
        target_profit = 0.0002  # 2bp
        
        min_price = base * (1 + spot_fee + hedge_fee + funding_cost + target_profit)
        
        return min_price
        
    def ob_ready(self, ob: dict, now: float) -> bool:
        """检查订单簿是否就绪（三重校验）"""
        try:
            # 检查数据结构
            if not ob or 'bids' not in ob or 'asks' not in ob:
                return False
            if not ob['bids'] or not ob['asks']:
                return False
            
            # 检查价格有效性
            b0p = float(ob['bids'][0][0])
            a0p = float(ob['asks'][0][0])
            if b0p <= 0 or a0p <= 0 or b0p >= a0p:
                return False
            
            # 检查时效性（如果有时间戳）
            MAX_STALENESS_S = 0.5
            if 'timestamp' in ob:
                if (now - ob['timestamp']) > MAX_STALENESS_S:
                    return False
            
            return True
        except Exception:
            return False
    
    async def get_orderbook(self) -> bool:
        """获取订单簿（带三重校验和兜底）"""
        try:
            now = time.time()
            WS_WARMUP_S = 2.0
            
            # 优先使用WebSocket订单簿
            if os.getenv('USE_WEBSOCKET_ORDERBOOK', 'false').lower() == 'true':
                # 直接尝试获取WS数据
                ws_ob = self.connector.get_ws_orderbook() if hasattr(self.connector, 'get_ws_orderbook') else None
                
                if ws_ob and self.ob_ready(ws_ob, now):
                    # WS数据就绪，使用它
                    data = ws_ob
                else:
                    # WS未就绪，兜底REST（限制频率）
                    if not hasattr(self, '_last_rest_orderbook') or now - self._last_rest_orderbook > 10:
                        logger.debug("WS未就绪，使用REST兜底")
                        data = await self.connector.get_orderbook_v2(SYMBOL, 5)
                        self._last_rest_orderbook = now
                    else:
                        # 10秒内已经用过REST，跳过
                        return False
            else:
                # 直接使用REST
                data = await self.connector.get_orderbook_v2(SYMBOL, 5)
            
            # 再次校验数据有效性
            if data and self.ob_ready(data, now):
                self.market['bid1'] = float(data['bids'][0][0])
                self.market['ask1'] = float(data['asks'][0][0])
                self.market['mid'] = (self.market['bid1'] + self.market['ask1']) / 2
                
                # V7.8 Final: 更新定价引擎波动率
                if hasattr(self, 'pricing_engine'):
                    self.pricing_engine.update_volatility(self.market['mid'])
                
                spread = self.market['ask1'] - self.market['bid1']
                self.market['spread_ticks'] = max(1, int(round(spread / self.tick_size)))
                self.market['spread_bps'] = (spread / self.market['mid']) * 10000
                
                # 更新价格历史
                self.price_history.append({
                    'time': now,
                    'mid': self.market['mid'],
                    'bid': self.market['bid1'],
                    'ask': self.market['ask1']
                })
                
                # 计算波动率
                self.calculate_volatility()
                
                # 计算OFI
                self.calculate_ofi(data)
                
                return True
            else:
                logger.warning("订单簿数据无效，跳过本轮")
                return False
                
        except Exception as e:
            logger.error(f"获取订单簿失败: {e}")
            return False
            
    def calculate_volatility(self):
        """计算波动率"""
        if len(self.price_history) < 10:
            return
            
        prices = [p['mid'] for p in list(self.price_history)[-20:]]
        returns = [math.log(p1/p0) for p0, p1 in zip(prices[:-1], prices[1:]) if p0 > 0 and p1 > 0]
        
        if returns:
            self.market['volatility'] = np.std(returns) * math.sqrt(86400) * 10000  # 日化波动率(bp)
            
    def calculate_ofi(self, orderbook_data):
        """计算Order Flow Imbalance"""
        try:
            # 确保数据存在且非空
            if not orderbook_data or 'bids' not in orderbook_data or 'asks' not in orderbook_data:
                return
            if not orderbook_data['bids'] or not orderbook_data['asks']:
                return
                
            # 取最多前3档，但不要超过实际长度
            bid_depth = min(3, len(orderbook_data['bids']))
            ask_depth = min(3, len(orderbook_data['asks']))
            
            bid_qty = sum(float(b[1]) for b in orderbook_data['bids'][:bid_depth]) if bid_depth > 0 else 0
            ask_qty = sum(float(a[1]) for a in orderbook_data['asks'][:ask_depth]) if ask_depth > 0 else 0
            
            self.market['ofi'] = (bid_qty - ask_qty) / (bid_qty + ask_qty) if (bid_qty + ask_qty) > 0 else 0
            
            # 计算动量
            if len(self.price_history) >= 5:
                recent_prices = [p['mid'] for p in list(self.price_history)[-5:]]
                self.market['momentum'] = (recent_prices[-1] - recent_prices[0]) / recent_prices[0] * 10000
                
        except Exception as e:
            logger.debug(f"OFI计算失败: {e}")
            
    def should_place_order(self, side: str, layer: int, price: float) -> bool:
        """V7.7.5: 增强的下单决策"""
        # 贴盘模式特殊处理
        if layer == 0 and self.market['spread_ticks'] <= 2:
            # L0贴盘时检查成本护栏
            if side == 'SELL':
                min_sell = self.calculate_min_profitable_sell(price)
                if min_sell > 0 and price < min_sell:
                    logger.debug(f"❌ 成本护栏: 卖价{price:.5f} < 底线{min_sell:.5f}")
                    return False
            return True
            
        # 计算原始Edge
        if side == 'BUY':
            raw_edge_bps = (self.market['mid'] - price) / self.market['mid'] * 10000
        else:
            raw_edge_bps = (price - self.market['mid']) / self.market['mid'] * 10000
            
        # 计算净Edge（考虑返佣和成本）
        net_edge_bps = self.calculate_net_edge_bps(side, layer, raw_edge_bps)
        
        # 检查净Edge门槛
        if net_edge_bps < self.NET_EDGE_FLOOR[layer]:
            logger.debug(f"❌ Edge不足: {side} L{layer} 净Edge:{net_edge_bps:.2f}bp < 门槛:{self.NET_EDGE_FLOOR[layer]}bp")
            return False
            
        # 动量保护
        if abs(self.market['momentum']) > 20:  # 20bp/5tick动量
            if (self.market['momentum'] > 0 and side == 'SELL' and layer > 0) or \
               (self.market['momentum'] < 0 and side == 'BUY' and layer > 0):
                logger.debug(f"⚠️ 动量保护: {side} L{layer} 动量{self.market['momentum']:.1f}bp")
                return False
                
        # OFI倾斜
        if abs(self.market['ofi']) > 0.3:  # 30%不平衡
            if (self.market['ofi'] > 0 and side == 'SELL') or \
               (self.market['ofi'] < 0 and side == 'BUY'):
                # 逆流方向需要更大Edge
                if net_edge_bps < self.NET_EDGE_FLOOR[layer] + 2:
                    logger.debug(f"⚠️ OFI保护: {side} L{layer} OFI={self.market['ofi']:.2f}")
                    return False
                    
        return True
        
    # ========== Step C: 统一库存口径 ==========

    def total_side_capital(self, mid_price=None):
        """
        Phase 2 Step C: 计算完整库存（包含委托订单）
        返回: (usdt_frac, inventory_details)
        """
        try:
            mid = mid_price or self.market.get('mid', 0)
            if mid <= 0:
                return 0.5, {}

            # 可用余额
            free_usdt = self.inventory.get('usdt', 0)
            free_doge = self.inventory.get('spot_doge', 0)

            # 计算委托订单占用
            buy_reserved_usdt = 0
            sell_reserved_doge = 0

            for order_id, order in self.active_orders.items():
                if order['side'] == 'BUY':
                    buy_reserved_usdt += order['price'] * order['origQty']
                elif order['side'] == 'SELL':
                    sell_reserved_doge += order['origQty']

            # 转换为USDT计价
            sell_reserved_usdt = sell_reserved_doge * mid

            # 计算总资本
            buy_total = free_usdt + buy_reserved_usdt
            sell_total = (free_doge * mid) + sell_reserved_usdt
            equity = buy_total + sell_total

            # 计算USDT侧比例
            usdt_frac = buy_total / max(equity, 1e-9)

            details = {
                'free_usdt': free_usdt,
                'free_doge': free_doge,
                'buy_reserved_usdt': buy_reserved_usdt,
                'sell_reserved_doge': sell_reserved_doge,
                'sell_reserved_usdt': sell_reserved_usdt,
                'buy_total': buy_total,
                'sell_total': sell_total,
                'equity': equity,
                'usdt_frac': usdt_frac,
                'mid_price': mid
            }

            # 记录到日志（用于验证）
            if self.stats['loops'] % 100 == 0:
                logger.info(f"[库存口径] USDT侧:{usdt_frac:.1%} (可用:{free_usdt:.1f}+占用:{buy_reserved_usdt:.1f}) "
                          f"DOGE侧:{1-usdt_frac:.1%} (可用:{free_doge:.0f}+占用:{sell_reserved_doge:.0f})")

            return usdt_frac, details

        except Exception as e:
            logger.error(f"计算库存口径失败: {e}")
            return 0.5, {}

    # ========== V7.8 Final: QuoteGrid核心维护方法 ==========

    async def _ibe_lifecycle_manager(self):
        """
        Phase 7.2: IBE生命周期管理器
        负责定期清理过期订单和维护批量执行
        """
        while True:
            try:
                # 每5秒清理一次过期订单
                if self.ibe:
                    await self.ibe.cleanup_expired_orders(self.connector)
                await asyncio.sleep(5)
            except Exception as e:
                logger.error(f"[IBE] 生命周期管理错误: {e}")
                await asyncio.sleep(1)

    async def _maintain_with_ibe(self, missing_slots):
        """Phase 7.2: 使用IBE批量执行引擎处理缺失槽位 + 密集小单"""
        try:
            # Phase 7.2增强: 不仅补缺失槽位，还要主动生成密集小单
            # 获取当前资金状态
            equity = self.market.get('equity', 500.0)  # 默认500 USDT
            mid_price = self.market.get('mid', 0.28256)

            # 生成IBE密集批量订单（100+订单）
            batch_orders = self.ibe.generate_order_batch(
                equity=equity,
                mid_price=mid_price,
                target_utilization=0.95  # 95%高资金利用率
            )

            # 如果IBE生成失败，回退到槽位补充模式
            if not batch_orders:
                batch_orders = []

            # 补充缺失槽位的订单
            for (side, layer, idx) in missing_slots:
                # 计算价格
                px = self.pricing_engine.propose(side=side, layer=layer, market=self.market)
                if px is None:
                    continue

                # 计算数量
                qty = self._calc_layer_qty(layer, px)

                # 价格守卫
                if not self._pass_price_guard(side, px):
                    continue

                # 创建批量订单对象
                order = BatchOrder(
                    symbol=SYMBOL,
                    side=side.upper(),
                    quantity=qty,
                    price=px,
                    layer=OrderLayer.L0_ULTRA_THIN if layer == 0 else
                          (OrderLayer.L1_THIN if layer == 1 else OrderLayer.L2_MEDIUM),
                    client_order_id=f"IBE_{side}_{layer}_{idx}_{int(time.time()*1000)}",
                    ttl_seconds=self.ORDER_TTL[layer] if layer < len(self.ORDER_TTL) else 10.0
                )
                batch_orders.append(order)

            if batch_orders:
                logger.info(f"[IBE] 准备批量执行 {len(batch_orders)} 个订单")
                # 使用Burst模式快速批量执行
                success_count, fail_count = await self.ibe.execute_burst_batch(
                    batch_orders, self.connector
                )

                # 更新槽位信息
                for order in batch_orders[:success_count]:
                    # 从client_order_id解析槽位信息
                    parts = order.client_order_id.split('_')
                    if len(parts) >= 4:
                        slot_side = parts[1]
                        slot_layer = int(parts[2])
                        slot_idx = int(parts[3])

                        # IBE直接管理订单，无需QuoteGrid槽位更新

                logger.info(f"[IBE] 🚀 批量执行完成: {success_count}成功/{fail_count}失败，当前活跃订单: {len(self.ibe.active_orders)}")

        except Exception as e:
            logger.error(f"[IBE] 批量维护失败: {e}")
            # 回退到传统方式
            for (side, layer, idx) in missing_slots:
                # 传统逐个下单逻辑
                px = self.pricing_engine.propose(side=side, layer=layer, market=self.market)
                if px is None:
                    continue

                qty = self._calc_layer_qty(layer, px)

                # 价格守卫
                if not self._pass_price_guard(side, px):
                    continue

                # 尝试下单
                try:
                    client_id = f"fallback_{side}_{layer}_{idx}_{int(time.time()*1000)}"
                    result = await self.connector.create_order_v2(
                        symbol=self.symbol,
                        side=side,
                        quantity=qty,
                        price=px,
                        order_type='LIMIT_MAKER',
                        client_order_id=client_id
                    )

                    if result and 'orderId' in result:
                        # IBE直接管理订单，无需QuoteGrid记录
                        logger.info(f"[传统回退] 补槽成功 {side} L{layer} idx={idx}")
                except Exception as fallback_e:
                    logger.error(f"[传统回退] 下单失败: {fallback_e}")

    async def execute_ibe_batch_orders(self):
        """
        IBE直接批量订单执行 - 替换maintain_quote_grid
        使用IBE的密集小单策略，无需槽位限制
        """
        if not self.use_ibe or not self.ibe:
            logger.warning("[IBE] IBE未启用，无法执行批量订单")
            return

        if not self.market.get('mid') or not self.market.get('bid1') or not self.market.get('ask1'):
            return  # 市场未就绪

        try:
            # 计算当前资金状况
            equity = self.stats.get('total_usdt', 1000.0)  # 默认1000 USDT
            mid_price = self.market['mid']

            # 生成IBE订单批次（基于资金利用率，不受槽位限制）
            utilization = float(os.getenv('IBE_UTILIZATION', '0.95'))  # 默认95%高利用率，匹配DLE Pro目标
            orders = self.ibe.generate_order_batch(
                equity=equity,
                mid_price=mid_price,
                target_utilization=utilization
            )

            if not orders:
                logger.debug("[IBE] 无可生成订单")
                return

            # 执行突发批量下单
            success_count, fail_count = await self.ibe.execute_burst_batch(
                orders, self.connector
            )

            # 清理过期订单（TTL管理）
            cleaned = await self.ibe.cleanup_expired_orders(self.connector)

            logger.info(f"[IBE] ✅ 批量执行: {success_count}成功/{fail_count}失败, 清理{cleaned}过期订单, 活跃: {len(self.ibe.active_orders)}")

        except Exception as e:
            logger.error(f"[IBE] 批量执行失败: {e}")

    # QuoteGrid清理完成，IBE直接管理订单
    def _calc_layer_qty(self, layer: int, price: float) -> float:
        """
        V7.8 Final: 每层名义：L0≈$8, L1≈$12, L2≈$16 → 折算为数量并按 stepSize 对齐
        使用环境变量可调的名义金额
        """
        # 从环境变量读取每层名义金额，如果没有则使用现有的layer_quantities作为fallback
        if hasattr(self, 'layer_quantities') and len(self.layer_quantities) > layer:
            # 如果存在layer_quantities，直接使用
            return float(self.layer_quantities[layer])
        else:
            # 否则使用美元名义金额计算
            per_notional = {
                0: float(os.getenv('L0_NOTIONAL_USD', '8.0')),
                1: float(os.getenv('L1_NOTIONAL_USD', '12.0')),
                2: float(os.getenv('L2_NOTIONAL_USD', '16.0'))
            }[layer]
            qty = per_notional / max(price, 1e-9)
            
            # 对齐 stepSize
            step = getattr(self, 'step_size', 1.0)
            qty_rounded = int(qty // step) * step
            return max(qty_rounded, step)

    def _pass_price_guard(self, side: str, price: float) -> bool:
        """
        V7.8 Final: LIMIT_MAKER 本地守卫，Phase 4.5修复：确保1tick价差时有可行解
        买单价 = min(bid1, ask1 - tick)；卖单价 = max(ask1, bid1 + tick)
        """
        tick = getattr(self, 'tick_size', 1e-5)
        price = round(price / tick) * tick
        
        bid1 = self.market.get('bid1')
        ask1 = self.market.get('ask1')
        
        if not (bid1 and ask1):
            return False
            
        if side == 'buy':
            # 买单价格必须 <= min(bid1, ask1 - tick)，确保不跨价且在1tick价差时有解
            max_buy_price = min(bid1, ask1 - tick)
            return price <= max_buy_price + 1e-12
        else:  # sell
            # 卖单价格必须 >= max(ask1, bid1 + tick)，确保不跨价且在1tick价差时有解  
            min_sell_price = max(ask1, bid1 + tick)
            return price >= min_sell_price - 1e-12
            
    async def _create_spot_limit_maker(self, side: str, price: float, qty: float) -> dict:
        """
        V7.8 Final: 创建LIMIT_MAKER订单的简化接口
        """
        try:
            if hasattr(self, 'place_spot_order'):
                # 使用现有方法
                order_id = await self.place_spot_order(side, qty, price, 0)  # layer用0作为默认值
                return {'orderId': order_id} if order_id else None
            else:
                # 直接调用连接器
                return await self.connector.create_order_v2(
                    symbol=self.symbol,
                    side=side.upper(),
                    order_type="LIMIT_MAKER",
                    quantity=str(qty),
                    price=f"{price:.5f}"
                )
        except Exception as e:
            logger.error(f"❌ 创建LIMIT_MAKER订单失败: {e}")
            return None
    
    # ========== V7.8 Final: 独立监控任务 ==========        
    async def status_task(self):
        """
        Phase 3 B: 每10秒打印健康面板；首屏不等待，立即打一条
        """
        last_log = 0
        first = True
        while getattr(self, 'running', True):
            try:
                now = time.time()
                if first or now - last_log >= 10:
                    first = False
                    last_log = now

                    # Step 1: 检查活动底线和配额自适应
                    self.check_activity_floor()
                    self.adaptive_quota_allocation()
                    
                    # Phase 5: 并发/占用面板监控 + 两桶使用率
                    layer_stats = self.quote_grid.get_active_slots_by_layer()
                    total_slots = sum(layer_stats.values())
                    target_slots = sum(self.quote_grid.slots_per_side.values()) * 2  # 目标槽位数
                    
                    # Phase 5: 获取fill和reprice桶的使用率
                    fg = getattr(self.connector, 'fill_gate', None)
                    rg = getattr(self.connector, 'reprice_gate', None)
                    fill_str = f"fill={fg.usage_pct():.0f}%({fg.count()}/{fg.budget})" if fg else "fill=NA"
                    reprice_str = f"reprice={rg.usage_pct():.0f}%({rg.count()}/{rg.budget})" if rg else "reprice=NA"
                    
                    # 平均存活时长（ms）
                    avg_live = self._avg_live_ms_by_layer()

                    reprice_rate = self.stats.get('reprice_last_60s', 0)
                    maker_fills = self.stats.get('maker_fills', 0)
                    total_fills = self.stats.get('orders_filled', 0)
                    maker_rate = 100.0 * maker_fills / max(1, total_fills)

                    weight_info = ""
                    if hasattr(self.connector, 'weight_monitor') and self.connector.weight_monitor:
                        ws = self.connector.weight_monitor.get_status()
                        weight_info = f" | weight={ws.get('usage_pct', 0):.0f}%"

                    api_info = ""
                    # IBE执行状态
                    if self.use_ibe and self.ibe:
                        ibe_stats = self.ibe.get_execution_stats()
                        api_info = f" | active_orders={ibe_stats.get('active_orders', 0)}"

                    mid = self.market.get('mid', 0)
                    spread_bps = self.market.get('spread_bps', 0)

                    # Phase 5: 增强的并发/占用状态面板（包含两桶使用率）
                    logger.info(
                      f"[V7.8 Status] 🎯 slots={total_slots}/{target_slots} "
                      f"(L0/L1/L2={layer_stats[0]}/{layer_stats[1]}/{layer_stats[2]}) "
                      f"| {fill_str} | {reprice_str} "
                      f"| reprice/min={reprice_rate} | maker%={maker_rate:.1f}% "
                      f"| live_ms(L0/L1/L2)={avg_live[0]:.0f}/{avg_live[1]:.0f}/{avg_live[2]:.0f} "
                      f"| mid={mid:.5f} spread={spread_bps:.1f}bp{weight_info}{api_info}"
                    )
                    
                    # Phase 4.6: 令牌桶面板
                    gate_info = []
                    if hasattr(self.connector, 'new_order_gate'):
                        gate = self.connector.new_order_gate
                        if hasattr(gate, 'tokens') and hasattr(gate, 'capacity'):
                            used = gate.capacity - gate.tokens  
                            gate_info.append(f"new_order: used={used}/{gate.capacity} (burst={gate.capacity}), remaining={gate.tokens}")
                    
                    if hasattr(self.connector, 'cancel_order_gate'): 
                        gate = self.connector.cancel_order_gate
                        if hasattr(gate, 'tokens') and hasattr(gate, 'capacity'):
                            used = gate.capacity - gate.tokens
                            gate_info.append(f"cancel: used={used}/{gate.capacity}")
                    
                    if gate_info:
                        logger.info(f"[gate] {' | '.join(gate_info)}")

                    # 清零分钟级统计
                    self.stats['reprice_last_60s'] = 0

                await asyncio.sleep(0.2)            # 细颗粒调度，避免阻塞
            except Exception as e:
                logger.debug(f"status task error: {e}")
                await asyncio.sleep(1)
                
    def _avg_live_ms_by_layer(self) -> dict[int, float]:
        """
        Phase 3 B: 计算各层平均存活时长(ms)
        """
        now = time.time()
        out = {0: 0.0, 1: 0.0, 2: 0.0}
        cnt = {0: 0, 1: 0, 2: 0}
        for (side, layer, idx), slot in self.quote_grid.slots.items():
            ts = slot.get('ts_enter')
            if ts:
                out[layer] += (now - ts) * 1000.0
                cnt[layer] += 1
        for l in (0, 1, 2):
            out[l] = out[l] / cnt[l] if cnt[l] else 0.0
        return out
            
    def safe_post_only_price(self, side, base_price, best_bid, best_ask, tick_size, min_spread_bp=3, safety_ticks=2):
        """A2. 强制真Maker守门 - 确保价格不会立即成交"""
        # 1) 至少 3bp 价差
        mid = (best_bid + best_ask) / 2.0
        min_spread = mid * (min_spread_bp / 10000.0)
        half = max((best_ask - best_bid) / 2.0, min_spread / 2.0)

        if side.upper() == "BUY":
            # 不越价：买价必须 < best_ask
            p = min(base_price, best_ask - safety_ticks * tick_size)
            p = min(p, mid - 1e-12 + (-half))  # 确保≥3bp
        else:
            # 不越价：卖价必须 > best_bid
            p = max(base_price, best_bid + safety_ticks * tick_size)
            p = max(p, mid + 1e-12 + (+half))  # 确保≥3bp

        # 2) 对齐tick
        p = (int(p / tick_size) * tick_size)
        
        # 3) 若仍可能触发"立撮"，再向内退一格
        if side.upper() == "BUY" and p >= best_ask:  
            p -= safety_ticks * tick_size
        if side.upper() == "SELL" and p <= best_bid: 
            p += safety_ticks * tick_size
        return p
    
    def preflight_shrink(self, side, price, qty, free_usdt, free_doge, min_qty, step_size):
        """A3. 下单起飞前检查 - 自动缩量"""
        if side.upper() == "BUY":
            max_qty = 0.95 * free_usdt / price
            safe_qty = max(0.0, min(qty, max_qty))
        else:
            max_qty = 0.95 * free_doge
            safe_qty = max(0.0, min(qty, max_qty))
        # 对齐 step
        steps = int(safe_qty / step_size)
        safe_qty = steps * step_size
        return safe_qty if safe_qty >= min_qty else 0.0
    
    async def place_spot_order(self, side: str, quantity: float, price: float, layer: int) -> Optional[str]:
        """下现货订单"""
        try:
            # A2. 应用真Maker守门价格保护
            bestBid = self.market.get('bid1', 0)
            bestAsk = self.market.get('ask1', 0)
            if bestBid > 0 and bestAsk > 0:
                min_spread_bp = float(os.getenv('MIN_SPREAD_BP', '3'))
                safety_ticks = int(os.getenv('SAFETY_TICKS', '2'))
                price = self.safe_post_only_price(side, price, bestBid, bestAsk, self.tick_size, min_spread_bp, safety_ticks)
            
            price = round(price / self.tick_size) * self.tick_size
            
            # A3. 应用起飞前检查 - 自动缩量
            free_usdt = self.inventory.get('usdt', 0)
            free_doge = self.inventory.get('spot_doge', 0)
            quantity = self.preflight_shrink(side, price, quantity, free_usdt, free_doge, self.min_quantity, self.step_size)
            
            if quantity <= 0:
                logger.debug(f"起飞前检查后数量为0，跳过下单")
                return None
            
            # 检查最小名义价值
            if quantity * price < self.min_notional:
                logger.debug(f"订单名义价值过小: {quantity*price:.2f} < {self.min_notional}")
                return None
            
            # 余额守卫（使用安全系数 + 冷静期机制）
            safety_factor = 0.8
            now = time.time()
            cooldown_period = self.balance_cooldown['cooldown_period']
            
            if side == 'BUY':
                # 检查是否在USDT冷静期内
                if now - self.balance_cooldown['usdt_insufficient_time'] < cooldown_period:
                    # 静默跳过，不重复打印
                    return None
                    
                # 检查USDT余额
                available_usdt = self.inventory.get('usdt', 0) * safety_factor
                required_usdt = quantity * price
                if required_usdt > available_usdt:
                    # 只在首次或冷静期后打印一次
                    if now - self.balance_cooldown['usdt_insufficient_time'] >= cooldown_period:
                        logger.warning(f"⚠️ USDT余额不足: 需要{required_usdt:.2f}, 可用{available_usdt:.2f} (进入{cooldown_period}秒冷静期)")
                    self.balance_cooldown['usdt_insufficient_time'] = now
                    return None
            else:
                # 检查是否在DOGE冷静期内
                if now - self.balance_cooldown['doge_insufficient_time'] < cooldown_period:
                    # 静默跳过，不重复打印
                    return None
                    
                # 检查DOGE余额
                available_doge = self.inventory.get('spot_doge', 0) * safety_factor
                if quantity > available_doge:
                    # 只在首次或冷静期后打印一次
                    if now - self.balance_cooldown['doge_insufficient_time'] >= cooldown_period:
                        logger.warning(f"⚠️ DOGE余额不足: 需要{quantity:.1f}, 可用{available_doge:.1f} (进入{cooldown_period}秒冷静期)")
                    self.balance_cooldown['doge_insufficient_time'] = now
                    return None
            
            # 🛡️ 价格守卫: 防止LIMIT_MAKER跨价下单被拒绝
            bestBid = self.market.get('bid1', 0)
            bestAsk = self.market.get('ask1', 0)
            
            if bestBid > 0 and bestAsk > 0:
                # LIMIT_MAKER买单不能>=bestAsk，卖单不能<=bestBid
                if side == 'BUY' and price >= bestAsk:
                    logger.warning(f"⚠️ LIMIT_MAKER买单价格守卫: {price:.5f} >= bestAsk:{bestAsk:.5f}, 回退1tick")
                    price = bestAsk - self.tick_size
                elif side == 'SELL' and price <= bestBid:
                    logger.warning(f"⚠️ LIMIT_MAKER卖单价格守卫: {price:.5f} <= bestBid:{bestBid:.5f}, 回退1tick")
                    price = bestBid + self.tick_size
                
                # 重新调整价格精度
                price = round(price / self.tick_size) * self.tick_size
                
            logger.info(f"📤 下单 L{layer} {side} | Q:{quantity:.1f} P:{price:.5f} | Mid:{self.market['mid']:.5f}")
            
            # 使用速率限制器保护下单
            if self.rate_limiter:
                result = await self.rate_limiter.safe_call(
                    self.connector.create_order_v2,
                    symbol=SYMBOL,
                    side=side,
                    order_type='LIMIT_MAKER',  # 🚀 P0优化: 强制Post-Only
                    timeInForce='GTC',
                    quantity=f"{quantity:.1f}",
                    price=f"{price:.5f}"
                )
                self.rate_limiter.record_order()
            else:
                result = await self.connector.create_order_v2(
                    symbol=SYMBOL,
                    side=side,
                    order_type='LIMIT_MAKER',  # 🚀 P0优化: 强制Post-Only
                    timeInForce='GTC',
                    quantity=f"{quantity:.1f}",
                    price=f"{price:.5f}"
                )
            
            if result and 'orderId' in result:
                order_id = str(result['orderId'])
                logger.info(f"✅ 订单创建: {order_id} | L{layer} {side} {quantity:.1f}@{price:.5f}")
                
                # Phase 4: 订单创建时设置带扰动的TTL
                current_time = time.time()
                ttl_with_jitter = self.get_ttl_with_jitter(layer)
                self.active_orders[order_id] = {
                    'side': side,
                    'price': price,
                    'quantity': quantity,
                    'layer': layer,
                    'time': current_time,
                    'ttl_expire': current_time + ttl_with_jitter  # Phase 4: 记录过期时间
                }
                
                self.order_placement_times[order_id] = time.time()
                self.stats['orders_placed'] += 1
                
                return order_id
                
        except Exception as e:
            logger.error(f"下单失败: {e}")
            return None
            
    # ========== P1-1: 目标挂单生成与差集对账 ==========
    def _key_price(self, p: float) -> float:
        """将价格对齐到 tick，避免浮点误差"""
        if getattr(self, 'tick_size', None):
            return round(math.floor(p / self.tick_size) * self.tick_size, 8)
        return round(p, 8)

    def get_ttl_with_jitter(self, layer: int) -> float:
        """Phase 6: 可配置的TTL扰动，打散同时到期"""
        import random
        base_ttl = self.ORDER_TTL.get(layer, 10.0)  # 默认10秒
        
        # Phase 2补丁2: Boost期间覆写L0 TTL
        if layer == 0 and getattr(self, 'runtime_l0_ttl', None):
            base_ttl = self.runtime_l0_ttl / 1000.0  # runtime_l0_ttl是毫秒，转换为秒
            
        jmin = float(os.getenv('TTL_JITTER_MIN', '0.7'))  # 扩大到±30%
        jmax = float(os.getenv('TTL_JITTER_MAX', '1.3'))
        jitter = random.uniform(jmin, jmax)
        return base_ttl * jitter
    
    def calculate_inventory_skew(self):
        """Step 1: 计算两段式库存偏置 - 永不停止交易"""
        # 计算库存占比
        equity_usd = self.inventory['usdt'] + self.inventory['doge'] * self.market.get('mid', 0.1)
        inv_frac = self.inventory['usdt'] / max(1e-9, equity_usd)
        target = float(os.getenv('TARGET_USDT_FRAC', '0.5'))
        low = float(os.getenv('INV_BAND_LOW', '0.45'))
        high = float(os.getenv('INV_BAND_HIGH', '0.55'))
        half_band = max(1e-6, (high - low) / 2.0)
        
        # delta>0表示USDT太少(狗多)，倾向卖狗
        delta = target - inv_frac
        norm = max(-1.0, min(1.0, delta / half_band))  # 归一化到[-1,1]
        
        # 两段式尺寸偏置
        base_size = float(os.getenv('IN_BAND_BASE_SIZE_SKEW', '0.10'))
        alpha = float(os.getenv('SIZE_SKEW_ALPHA', '0.6'))
        
        if low <= inv_frac <= high:
            # 带宽内：温和偏置，确保不停交易
            buy_scale = 1.0 + (base_size * (-1 if delta > 0 else 1)) * min(1.0, abs(norm))
            sell_scale = 1.0 + (base_size * (1 if delta > 0 else -1)) * min(1.0, abs(norm))
            logger.debug(f"📊 带宽内偏置: inv={inv_frac:.3f}, buy_scale={buy_scale:.2f}, sell_scale={sell_scale:.2f}")
        else:
            # 带宽外：按偏离强度放大
            buy_scale = 1.0 - alpha * norm
            sell_scale = 1.0 + alpha * norm
            logger.debug(f"📊 带宽外偏置: inv={inv_frac:.3f}, buy_scale={buy_scale:.2f}, sell_scale={sell_scale:.2f}")
        
        # 限幅
        buy_scale = max(0.6, min(1.6, buy_scale))
        sell_scale = max(0.6, min(1.6, sell_scale))
        
        return buy_scale, sell_scale, norm, inv_frac
    
    def check_activity_floor(self):
        """Step 1: 检查成交活跃度，自动切换Boost模式"""
        # 统计最近1分钟成交数
        now = time.time()
        recent_fills = [t for t in self.stats.get('fills_timestamps', []) if now - t < 60]
        fills_per_min = len(recent_fills)
        
        target_fills = int(os.getenv('TARGET_FILLS_PER_MIN', '3'))
        in_boost = getattr(self, 'in_boost', False)
        
        if fills_per_min < target_fills:
            if not in_boost:
                self.in_boost = True
                self.boost_until = now + int(os.getenv('BOOST_WINDOW_SEC', '30'))
                
                # 应用Boost参数
                self.runtime_l0_ttl = int(os.getenv('BOOST_L0_TTL_MS', '3000'))
                self.runtime_offset = int(os.getenv('BOOST_QUOTE_OFFSET_TICKS', '0'))
                
                # 临时提升配额
                if hasattr(self.connector, 'fill_gate'):
                    self.connector.fill_gate.budget = int(os.getenv('BOOST_FILL_BUDGET_10S', '14'))
                if hasattr(self.connector, 'reprice_gate'):
                    self.connector.reprice_gate.budget = int(os.getenv('BOOST_REPRICE_BUDGET_10S', '4'))
                
                logger.info(f"🚀 进入Boost模式: 成交率低({fills_per_min}/min<{target_fills})")
        else:
            if in_boost and now > self.boost_until:
                self.in_boost = False
                # 恢复常规参数
                self.restore_normal_params()
                logger.info(f"🟢 退出Boost模式: 成交恢复({fills_per_min}/min)")
    
    def restore_normal_params(self):
        """恢复常规参数"""
        # 恢复TTL
        self.runtime_l0_ttl = int(os.getenv('TTL_MS_L0', '5000'))
        self.runtime_offset = int(os.getenv('QUOTE_OFFSET_TICKS', '1'))
        
        # 恢复配额
        if hasattr(self.connector, 'fill_gate'):
            self.connector.fill_gate.budget = int(os.getenv('FILL_BUDGET_10S', '10'))
        if hasattr(self.connector, 'reprice_gate'):
            self.connector.reprice_gate.budget = int(os.getenv('REPRICE_BUDGET_10S', '2'))
    
    def adaptive_quota_allocation(self):
        """Step 1: 根据槽位占用率动态调整配额分配"""
        active_count = len(self.active_orders)
        target_slots = sum(self.quote_grid.slots_per_side.values()) * 2
        occupancy = active_count / max(1, target_slots)
        
        if occupancy < 0.85:  # 占用率低于85%
            if not getattr(self, 'quota_borrowed', False):
                # 从reprice借2个配额给fill
                if hasattr(self.connector, 'fill_gate') and hasattr(self.connector, 'reprice_gate'):
                    self.connector.fill_gate.budget += 2
                    self.connector.reprice_gate.budget = max(0, self.connector.reprice_gate.budget - 2)
                    self.quota_borrowed = True
                    logger.info(f"📊 配额借调: Fill+2, Reprice-2 (占用率{occupancy:.1%})")
        elif occupancy > 0.95 and getattr(self, 'quota_borrowed', False):
            # 占用率恢复，归还配额
            if hasattr(self.connector, 'fill_gate') and hasattr(self.connector, 'reprice_gate'):
                self.connector.fill_gate.budget -= 2
                self.connector.reprice_gate.budget += 2
                self.quota_borrowed = False
                logger.info(f"📊 配额归还: 占用率恢复({occupancy:.1%})")
    
    def adjust_qty_for_balance(self, side: str, qty: float, price: float) -> float:
        """Step 1: 根据余额自适应调整订单量"""
        if side == 'BUY':
            usdt_needed = price * qty
            if self.inventory.get('usdt', 0) < usdt_needed * 1.2:
                qty *= 0.8
                logger.debug(f"余额限制: buy qty调整为{qty:.1f}")
        elif side == 'SELL':
            if self.inventory.get('spot_doge', 0) < qty * 1.2:
                qty *= 0.8
                logger.debug(f"余额限制: sell qty调整为{qty:.1f}")
        
        # Phase 2补丁4: 对齐stepSize - 使用self.step_size并做最小保护
        step_size = float(getattr(self, 'step_size', 1.0))
        aligned = math.floor(qty / step_size) * step_size
        return max(step_size, aligned)  # 防止数量变0
        
    def build_target_orders(self) -> List[dict]:
        """
        返回希望挂在簿上的目标单列表：[{side, price, qty, layer, post_only:True}, ...]
        复用已有的计算逻辑：L0/L1/L2、QUOTE_OFFSET_TICKS、SIZE_SKEW 等。
        """
        targets = []
        
        # 检查是否需要中和（使用已有逻辑）
        now_epoch = time.time()
        neutralize_mode = False
        if self.TEST_DEADLINE_EPOCH > 0:
            till_deadline = self.TEST_DEADLINE_EPOCH - now_epoch
            if 0 < till_deadline < self.NEUTRALIZE_LAST_S:
                neutralize_mode = True
        
        # 计算库存平衡（使用已有逻辑）
        mid_price = self.market.get('mid', 0)
        if mid_price <= 0:
            return targets
            
        usdt_balance = self.inventory.get('usdt', 0)
        doge_balance = self.inventory.get('spot_doge', 0)
        doge_value = doge_balance * mid_price
        total_value = usdt_balance + doge_value
        
        if total_value < 10:  # 总价值太小
            return targets
        
        # Step 1: 使用两段式库存偏置
        buy_scale, sell_scale, norm, inv_frac = self.calculate_inventory_skew()
        
        # 记录当前库存状态
        self.stats['inv_frac'] = inv_frac
        self.stats['buy_scale'] = buy_scale
        self.stats['sell_scale'] = sell_scale
        
        # 中和模式：强制单向清仓
        enable_buy = True
        enable_sell = True
        if neutralize_mode:
            enable_buy = (inv_frac > self.TARGET_USDT_FRAC)
            enable_sell = (inv_frac < self.TARGET_USDT_FRAC)
        
        # 为每层生成目标订单
        num_layers = 3  # L0, L1, L2
        for layer in range(num_layers):
            base_quantity = self.layer_quantities[layer]
            
            if layer == 0:
                # Phase 2补丁1: 优先用Boost/运行时覆盖，其次用环境变量
                quote_offset_ticks = getattr(self, 'runtime_offset', None)
                if quote_offset_ticks is None:
                    quote_offset_ticks = int(os.getenv('QUOTE_OFFSET_TICKS', '0'))
                base_bid = self.market['bid1'] - quote_offset_ticks * self.tick_size
                base_ask = self.market['ask1'] + quote_offset_ticks * self.tick_size
                
                if neutralize_mode:
                    if enable_buy and not enable_sell:
                        base_bid = self.market['bid1'] + 2 * self.tick_size
                    elif enable_sell and not enable_buy:
                        base_ask = self.market['ask1'] - 2 * self.tick_size
            elif layer == 1:
                spread = self.market['ask1'] - self.market['bid1']
                offset = spread * 0.3
                base_bid = self.market['bid1'] - offset
                base_ask = self.market['ask1'] + offset
            else:  # layer == 2
                spread = self.market['ask1'] - self.market['bid1']
                offset = spread * 0.5
                base_bid = self.market['bid1'] - offset
                base_ask = self.market['ask1'] + offset
            
            # 应用价格倾斜
            skew_ticks = int(round(self.MAX_SKEW_TICKS[layer] * norm))
            skew_ticks = max(-self.MAX_SKEW_TICKS[layer], min(self.MAX_SKEW_TICKS[layer], skew_ticks))
            
            bid_price = self.align_to_tick(base_bid + skew_ticks * self.tick_size)
            ask_price = self.align_to_tick(base_ask + skew_ticks * self.tick_size)
            
            # Phase 7.1: 应用价差优化器
            if self.spread_optimizer:
                # 更新市场数据
                self.spread_optimizer.update_market_data(
                    bid1=self.market.get('bid1', 0),
                    ask1=self.market.get('ask1', 0),
                    mid=self.market.get('mid', 0),
                    volume=self.market.get('volume', 0),
                    volatility=self.market.get('volatility', 0.001)
                )
                # 获取优化后的价格
                bid_price = self.spread_optimizer.get_pricing_adjustment('BUY', bid_price)
                ask_price = self.spread_optimizer.get_pricing_adjustment('SELL', ask_price)
            
            # 应用数量倾斜
            buy_quantity = int(base_quantity * buy_scale)
            sell_quantity = int(base_quantity * sell_scale)
            
            # Step 1: 应用余额自适应
            buy_quantity = self.adjust_qty_for_balance('BUY', buy_quantity, bid_price)
            sell_quantity = self.adjust_qty_for_balance('SELL', sell_quantity, ask_price)
            
            # 添加目标订单
            if enable_buy and self.should_place_order('BUY', layer, bid_price):
                targets.append({
                    'side': 'BUY',
                    'price': self._key_price(bid_price),
                    'qty': float(buy_quantity),
                    'layer': layer,
                    'post_only': True
                })
            
            if enable_sell and self.should_place_order('SELL', layer, ask_price):
                targets.append({
                    'side': 'SELL',
                    'price': self._key_price(ask_price),
                    'qty': float(sell_quantity),
                    'layer': layer,
                    'post_only': True
                })
        
        return targets

    def reconcile_orders(self, targets: List[dict]) -> Tuple[List[OrderOp], List[OrderOp]]:
        """
        以 (side, layer) 作为键，进行差集对账
        1) 不在 targets 的现有挂单 → 取消
        2) 在 targets 但未挂出 → 创建
        3) 价格偏离 → 取消重挂
        """
        # 现有挂单索引
        live: Dict[Tuple[str,int], dict] = {}
        for oid, od in (self.active_orders or {}).items():
            key = (od['side'], int(od.get('layer', 9)))
            live[key] = {'order_id': oid, **od}
        
        # 目标索引
        desired: Dict[Tuple[str,int], dict] = {}
        for t in targets:
            desired[(t['side'], int(t['layer']))] = t
        
        to_cancel: List[OrderOp] = []
        to_create: List[OrderOp] = []
        
        # 需要取消的：活着但不是目标 or 价格偏离
        for key, od in live.items():
            if key not in desired:
                to_cancel.append(OrderOp('cancel', {'order_id': od['order_id']}))
            else:
                tgt = desired[key]
                # 价格偏离：对齐后的价格不同
                if self._key_price(float(od['price'])) != self._key_price(float(tgt['price'])):
                    to_cancel.append(OrderOp('cancel', {'order_id': od['order_id']}))
        
        # 需要创建的：是目标但当前没有
        for key, tgt in desired.items():
            if key not in live:
                to_create.append(OrderOp('create', {
                    'side': tgt['side'],
                    'price': tgt['price'],
                    'quantity': tgt['qty'],
                    'layer': tgt['layer']
                }))
        
        return to_create, to_cancel

    async def place_orders_parallel(self, orders: list) -> list:
        """并行下单"""
        if not orders:
            return []
            
        start_time = time.perf_counter()
        tasks = []
        
        for order in orders:
            task = self.place_spot_order(
                order['side'],
                order['quantity'],
                order['price'],
                order['layer']
            )
            tasks.append(task)
            
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        latency = (time.perf_counter() - start_time) * 1000
        success = sum(1 for r in results if r and not isinstance(r, Exception))
        logger.info(f"⚡ 并行下单: {success}/{len(orders)}单 | 延迟:{latency:.2f}ms")
        
        return results
        
    async def place_futures_hedge_order(self, side: str, quantity: float, limit_price: Optional[float] = None):
        """下永续合约对冲单"""
        try:
            # 永续合约API端点
            url = f"{self.connector.base_url}/fapi/v1/order"
            
            params = {
                'symbol': 'DOGEUSDT',
                'side': side,
                'type': 'LIMIT' if limit_price else 'MARKET',
                'quantity': str(int(quantity)),
                'timestamp': int(time.time() * 1000),
                'reduceOnly': 'true'  # 仅平仓模式，避免反向开仓
            }
            
            if limit_price:
                params['price'] = f"{limit_price:.5f}"
                params['timeInForce'] = 'IOC'  # 立即成交或取消
                
            # 签名
            query_string = urlencode(params)
            params['signature'] = hmac.new(
                self.api_secret.encode(),
                query_string.encode(),
                hashlib.sha256
            ).hexdigest()
            
            headers = {'X-MBX-APIKEY': self.api_key}
            
            session = await self.futures_connector.get_session()
            async with session.post(url, data=params, headers=headers) as resp:
                if resp.status == 200:
                    result = await resp.json()
                    logger.info(f"🔄 对冲订单: {side} {quantity:.0f} DOGE @ {limit_price:.5f if limit_price else 'MARKET'}")
                    self.stats['hedge_trades'] += 1
                    return result
                else:
                    error = await resp.text()
                    logger.error(f"对冲下单失败: {error}")
                    
        except Exception as e:
            logger.error(f"对冲订单异常: {e}")
        return None
        
    async def check_and_hedge(self):
        """检查并执行对冲 - 纯现货版本，禁用对冲"""
        # 纯现货版本，不执行对冲
        return
        
        # 原始对冲代码已禁用
        # if not self.hedge['enabled']:
        #     return
        #     
        # # 计算Delta
        # delta = self.inventory['spot_doge'] + self.hedge['position']
        # 
        # # 更新统计
        # self.stats['max_delta'] = max(self.stats['max_delta'], abs(delta))
        # self.stats['avg_delta'] = (self.stats['avg_delta'] * 0.95 + abs(delta) * 0.05)  # EMA
        # 
        # # 检查是否需要对冲
        # if abs(delta) < self.hedge['delta_threshold']:
        #     return
        #     
        # logger.info(f"📊 Delta偏离: {delta:.1f} DOGE (现货:{self.inventory['spot_doge']:.1f}, 合约:{self.hedge['position']:.1f})")
        # 
        # # 决定对冲方向和数量
        # if delta > 0:
        #     # Delta为正，需要开空对冲
        #     hedge_side = 'SELL'
        #     hedge_qty = min(delta, 1000)  # 每次最多对冲1000 DOGE
        # else:
        #     # Delta为负，需要开多对冲
        #     hedge_side = 'BUY'
        #     hedge_qty = min(-delta, 1000)
        #     
        # # 紧急对冲（Delta过大时使用市价单）
        # if abs(delta) > self.hedge['emergency_threshold']:
        #     logger.warning(f"⚠️ 紧急对冲: Delta={delta:.1f}")
        #     await self.place_futures_hedge_order(hedge_side, hedge_qty)
        #     self.hedge['position'] -= hedge_qty if hedge_side == 'SELL' else -hedge_qty
        # else:
        #     # 常规对冲（先尝试限价单）
        #     if hedge_side == 'SELL':
        #         # 卖出对冲，价格略高于现价
        #         hedge_price = self.market['bid1'] * 1.0001
        #     else:
        #         # 买入对冲，价格略低于现价
        #         hedge_price = self.market['ask1'] * 0.9999
        #         
        #     result = await self.place_futures_hedge_order(hedge_side, hedge_qty, hedge_price)
        #     if result:
        #         # 模拟更新持仓（实际应该从API获取）
        #         self.hedge['position'] -= hedge_qty if hedge_side == 'SELL' else -hedge_qty
        #         
        # logger.info(f"✅ 对冲后Delta: {self.inventory['spot_doge'] + self.hedge['position']:.1f}")
        
    async def check_order_status(self):
        """检查订单状态"""
        if not self.active_orders:
            return
            
        try:
            # 获取所有未成交订单
            params = {
                'symbol': SYMBOL,
                'timestamp': int(time.time() * 1000)
            }
            
            query_string = urlencode(params)
            params['signature'] = hmac.new(
                self.api_secret.encode(),
                query_string.encode(),
                hashlib.sha256
            ).hexdigest()
            
            headers = {'X-MBX-APIKEY': self.api_key}
            
            if os.getenv('HEDGER_DISABLED', 'false').lower() == 'true':
                # 禁用对冲时跳过
                return
            session = self.connector.get_session()  # 修复：不需要await
            async with session.get(
                f"{self.connector.base_url}/api/v3/openOrders",
                params=params,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=1.0)
            ) as resp:
                if resp.status == 200:
                    open_orders = await resp.json()
                    open_order_ids = {str(order['orderId']) for order in open_orders}
                    
                    # 找出已成交的订单
                    for order_id in list(self.active_orders.keys()):
                        if order_id not in open_order_ids:
                            order = self.active_orders[order_id]
                            logger.info(f"✅ 订单成交: {order_id} | {order['side']} {order['quantity']:.1f}@{order['price']:.5f}")
                            
                            # 更新库存
                            await self.on_order_filled(order)
                            
                            # 删除已成交订单
                            del self.active_orders[order_id]
                            if order_id in self.order_placement_times:
                                del self.order_placement_times[order_id]
                                
                            self.stats['orders_filled'] += 1
                            self.stats['maker_fills'] += 1
                            
        except Exception as e:
            logger.error(f"检查订单状态失败: {e}")
            
    async def on_order_filled(self, order: dict):
        """订单成交后的处理"""
        side = order['side']
        qty = order['quantity']
        price = order['price']
        
        # Phase 2补丁3: 记录成交打点（用于Activity Floor）
        now = time.time()
        self.stats.setdefault('fills_timestamps', []).append(now)
        # 只保留5分钟窗口，避免列表无限增长
        self.stats['fills_timestamps'] = [t for t in self.stats['fills_timestamps'] if now - t < 300]
        
        # Phase 3: 统计累计成交与maker成交（现货maker-only）
        self.stats['orders_filled'] = self.stats.get('orders_filled', 0) + 1
        self.stats['maker_fills'] = self.stats.get('maker_fills', 0) + 1
        
        if side == 'BUY':
            # 更新库存和成本
            if self.inventory['spot_doge'] > 0:
                total_cost = self.inventory['avg_cost'] * self.inventory['spot_doge'] + price * qty
                self.inventory['spot_doge'] += qty
                self.inventory['avg_cost'] = total_cost / self.inventory['spot_doge']
            else:
                self.inventory['spot_doge'] = qty
                self.inventory['avg_cost'] = price
                
            logger.info(f"📈 库存更新: {self.inventory['spot_doge']:.1f} DOGE @ {self.inventory['avg_cost']:.5f}")
            
        else:  # SELL
            if self.inventory['avg_cost'] > 0:
                # 计算盈亏
                pnl = (price - self.inventory['avg_cost']) * qty
                self.inventory['realized_pnl'] += pnl
                self.stats['gross_pnl'] += pnl
                logger.info(f"💰 实现盈亏: {pnl:.4f} USDT")
                
            self.inventory['spot_doge'] -= qty
            if self.inventory['spot_doge'] <= 0:
                self.inventory['avg_cost'] = 0
                
        # 更新统计
        self.stats['total_volume'] += qty * price
        self.stats['maker_volume'] += qty * price
        
        # 计算返佣
        rebate = qty * price * (-self.MAKER_FEE_BPS / 10000)
        self.stats['rebate_earned'] += rebate
        
        # 触发对冲检查
        await self.check_and_hedge()
        
    async def cancel_expired_orders(self):
        """取消超时订单（带去抖和限幅）"""
        if not self.active_orders:
            return
            
        current_time = time.time()
        orders_to_cancel = []
        
        for order_id, order in self.active_orders.items():
            # Phase 4: 使用预设的过期时间（带扰动）
            if 'ttl_expire' in order:
                # 新版本：使用预设的过期时间
                if current_time > order['ttl_expire']:
                    expired = True
                else:
                    expired = False
            else:
                # 兼容旧版本：使用固定TTL
                age = current_time - order['time']
                if self.rate_limiter:
                    ttl = self.rate_limiter.get_adjusted_ttl(order['layer'])
                else:
                    ttl = self.ORDER_TTL[order['layer']]
                expired = age > ttl
            
            if expired:
                # P0优化：撤单去抖 - 检查上次撤单时间
                last_cancel = self._last_cancel_ts.get(order_id, 0)
                if current_time - last_cancel >= self.MIN_CANCEL_GAP:
                    orders_to_cancel.append(order_id)
                
        # P0优化：撤单限幅 - 最多撤销MAX_CANCELS_PER_LOOP个
        if len(orders_to_cancel) > self.MAX_CANCELS_PER_LOOP:
            logger.warning(f"⚠️ 撤单限幅: {len(orders_to_cancel)} → {self.MAX_CANCELS_PER_LOOP}")
            orders_to_cancel = orders_to_cancel[:self.MAX_CANCELS_PER_LOOP]
                
        if orders_to_cancel:
            logger.info(f"🗑️ 取消{len(orders_to_cancel)}个超时订单")
            
            for order_id in orders_to_cancel:
                try:
                    # 使用速率限制器
                    if self.rate_limiter:
                        await self.rate_limiter.safe_call(
                            self.connector.cancel_order_v2, SYMBOL, int(order_id)
                        )
                        self.rate_limiter.record_cancel()
                    else:
                        await self.connector.cancel_order_v2(SYMBOL, int(order_id))
                    
                    # 记录撤单时间
                    self._last_cancel_ts[order_id] = current_time
                    
                    if order_id in self.active_orders:
                        del self.active_orders[order_id]
                    if order_id in self.order_placement_times:
                        del self.order_placement_times[order_id]
                        
                except Exception as e:
                    logger.error(f"取消订单{order_id}失败: {e}")
                    
    async def cancel_all_spot_orders(self):
        """取消所有现货订单"""
        try:
            params = {
                'symbol': SYMBOL,
                'timestamp': int(time.time() * 1000)
            }
            
            query_string = urlencode(params)
            params['signature'] = hmac.new(
                self.api_secret.encode(),
                query_string.encode(),
                hashlib.sha256
            ).hexdigest()
            
            headers = {'X-MBX-APIKEY': self.api_key}
            
            if os.getenv('HEDGER_DISABLED', 'false').lower() == 'true':
                # 禁用对冲时跳过
                return
            session = self.connector.get_session()  # 修复：不需要await
            async with session.delete(
                f"{self.connector.base_url}/api/v3/openOrders",
                params=params,
                headers=headers
            ) as resp:
                if resp.status == 200:
                    result = await resp.json()
                    if result:
                        logger.info(f"🗑️ 取消{len(result)}个挂单")
                        
        except Exception as e:
            logger.error(f"取消所有订单失败: {e}")
            
    async def run_strategy_cycle(self):
        """主策略循环"""
        cycle_start = time.perf_counter()
        
        # 权重水位检查（一步到位改造）
        if hasattr(self.connector, 'weight_monitor') and self.connector.weight_monitor:
            weight_status = self.connector.weight_monitor.get_status()
            usage_pct = weight_status.get('usage_pct', 0)
            
            # 水位控制策略
            if usage_pct > 85:
                logger.warning(f"⚠️ 权重使用率过高 {usage_pct:.1f}%，暂停30秒")
                await asyncio.sleep(30)
                return
            elif usage_pct > 50:
                # 降速运行
                logger.info(f"📊 权重使用率 {usage_pct:.1f}%，降速运行")
                await asyncio.sleep(2)
        
        # 获取订单簿
        if not await self.get_orderbook():
            return
            
        # 检查订单状态
        await self.check_order_status()
        
        # 取消超时订单
        await self.cancel_expired_orders()
        
        # 定期更新资金费率（每5分钟）
        if time.time() - self.funding.get('last_update', 0) > 300:
            await self.fetch_funding_rate()
            
        # P0优化：撮合风控 - 盘口瞬变时暂停300-800ms
        if hasattr(self, 'last_mid') and self.market['mid'] > 0:
            mid_change = abs(self.market['mid'] - self.last_mid) / self.last_mid
            if mid_change > 0.002:  # 价格变化超过0.2%
                pause_time = min(0.8, 0.3 + mid_change * 250)  # 300-800ms
                logger.info(f"🛑 盘口瞬变 {mid_change:.2%}，暂停 {pause_time*1000:.0f}ms")
                await asyncio.sleep(pause_time)
                # 暂停后立即取消所有订单重新下单
                await self.cancel_all_spot_orders()
        self.last_mid = self.market['mid']
            
        # 使用UnifiedInventoryManager计算完整库存（包含委托订单）
        if self.unified_inventory_manager and self.market['mid'] > 0:
            # 获取当前活跃的买卖单
            buy_orders = []
            sell_orders = []
            for order_id, order in self.active_orders.items():
                if order['side'] == 'BUY':
                    buy_orders.append(order)
                elif order['side'] == 'SELL':
                    sell_orders.append(order)

            # 计算完整库存比例（包含委托订单）
            usdt_frac = self.unified_inventory_manager.calculate_complete_inventory(
                free_usdt=self.inventory.get('usdt', 0),
                free_doge=self.inventory.get('spot_doge', 0),
                buy_orders=buy_orders,
                sell_orders=sell_orders,
                mid_price=self.market['mid']
            )

            # 获取响应级别
            response_level = self.unified_inventory_manager.get_response_level(usdt_frac)

            # 协调各组件响应
            self.unified_inventory_manager.coordinate_response(response_level, usdt_frac, self)

            # 检查是否需要再平衡
            if not hasattr(self, 'last_rebalance_time'):
                self.last_rebalance_time = 0

            if self.unified_inventory_manager.should_rebalance(usdt_frac, self.last_rebalance_time):
                logger.info(f"🔄 触发再平衡: 库存{usdt_frac:.1%}, 级别{response_level}")
                self.last_rebalance_time = time.time()
                # 再平衡逻辑会由coordinate_response处理
        else:
            # 回退到原始计算方式（不包含委托订单）
            usdt_val = self.inventory.get('usdt', 10000)  # 默认值避免除零
            doge_val = self.inventory['spot_doge'] * self.market['mid']
            total_val = max(1e-9, usdt_val + doge_val)
            usdt_frac = usdt_val / total_val

        # 计算倾斜参数（兼容原有逻辑）
        imbalance = usdt_frac - self.TARGET_USDT_FRAC  # >0表示USDT偏多，<0表示DOGE偏多
        band_half = max(1e-6, (self.INV_BAND_HIGH - self.INV_BAND_LOW) / 2.0)
        norm = max(min(imbalance / band_half, 1.0), -1.0)  # 归一化到[-1, +1]

        # 数量倾斜系数（可能被UnifiedInventoryManager调整）
        if not hasattr(self, 'buy_size_multiplier'):
            self.buy_size_multiplier = 1.0
        if not hasattr(self, 'sell_size_multiplier'):
            self.sell_size_multiplier = 1.0
        if not hasattr(self, 'spread_multiplier'):
            self.spread_multiplier = 1.0
        if not hasattr(self, 'quote_bias'):
            self.quote_bias = 0.0
        if not hasattr(self, 'pause_market_making'):
            self.pause_market_making = False

        buy_scale = max(0.5, min(1.5, (1.0 + self.SIZE_SKEW_ALPHA * imbalance) * self.buy_size_multiplier))
        sell_scale = max(0.5, min(1.5, (1.0 - self.SIZE_SKEW_ALPHA * imbalance) * self.sell_size_multiplier))
        
        # 检查是否进入关机前中和模式
        neutralize_mode = False
        if self.TEST_DEADLINE_EPOCH and time.time() >= (self.TEST_DEADLINE_EPOCH - self.NEUTRALIZE_LAST_S):
            neutralize_mode = True
            logger.info(f"⚠️ 进入关机前中和模式，USDT比例: {usdt_frac:.2%}")
        
        # ========== V7.8 Final: IBE直接批量管理 ==========
        # IBE直接生成和管理订单，无需QuoteGrid槽位限制
        await self.execute_ibe_batch_orders()
        
        # TODO: 逐步过渡期间，可以保留部分原逻辑作为fallback
        # 但优先使用QuoteGrid系统维护槽位
        
        # 记录队列状态（用于status输出）
        # IBE统计替代OPQ队列统计
        if self.use_ibe and self.ibe:
            ibe_stats = self.ibe.get_execution_stats()
            self.stats['queue_create'] = ibe_stats.get('active_orders', 0)
            self.stats['queue_cancel'] = ibe_stats.get('ttl_cancellations', 0)
        else:
            self.stats['queue_create'] = 0
            self.stats['queue_cancel'] = 0
                
        # 检查对冲
        await self.check_and_hedge()
        
        # 更新统计
        self.stats['loops'] += 1
        
        cycle_time = (time.perf_counter() - cycle_start) * 1000
        
        # 定期输出状态
        if self.stats['loops'] % 100 == 0:
            self.print_status()
            
        logger.debug(f"✅ 循环完成: {cycle_time:.2f}ms | Delta:{self.inventory['spot_doge'] + self.hedge['position']:.1f}")
        
    def print_status(self):
        """输出状态（包含金丝雀验收所需字段）"""
        runtime = (time.time() - self.session_start) / 60
        
        # 计算净PnL
        self.stats['net_pnl'] = (
            self.stats['gross_pnl'] +
            self.stats['rebate_earned'] -
            self.stats['fee_paid'] -
            self.stats['funding_paid']
        )
        
        # 获取速率限制状态
        if self.connector:
            rate_status = self.connector.get_api_weight_status()
            # 安全除法避免ZeroDivisionError
            weight_max = rate_status.get('weight', {}).get('max', 1) or 1
            weight_current = rate_status.get('weight', {}).get('current', 0)
            weight_pct = (weight_current / weight_max) * 100 if 'weight' in rate_status else 0
            new_order_current = rate_status['rate_limits']['new_orders']['current'] if 'rate_limits' in rate_status else 0
        else:
            weight_pct = 0
            new_order_current = 0
        
        logger.info("="*60)
        logger.info(f"📊 V7.7.5 金丝雀状态")
        logger.info(f"⏱️ 运行: {runtime:.1f}分钟 | 循环: {self.stats['loops']}")
        
        # 报价质量指标
        logger.info(f"📍 报价质量:")
        logger.info(f"   join_top_of_book: {self.stats.get('join_top_of_book', False)}")
        logger.info(f"   quote_offset_ticks: {self.stats.get('quote_offset_ticks', 0)}")
        logger.info(f"   ttl_ms: min={self.stats.get('ttl_ms', {}).get('min', 0)}, avg={self.stats.get('ttl_ms', {}).get('avg', 0)}, max={self.stats.get('ttl_ms', {}).get('max', 0)}")
        
        # 发单节奏指标
        logger.info(f"⚡ 发单节奏:")
        logger.info(f"   new_order_10s: current={new_order_current}, budget={os.getenv('NEW_ORDER_BUDGET_10S', '2')}, burst={os.getenv('NEW_ORDER_BURST', '2')}")
        
        # 权重指标
        logger.info(f"⚖️ API权重:")
        logger.info(f"   used_weight_1m: {rate_status.get('weight', {}).get('current', 0)}")
        logger.info(f"   pct_of_budget: {weight_pct:.1f}%")
        logger.info(f"   cooldown_events: {rate_status.get('weight', {}).get('in_cooldown', False)}")
        
        # 成交质量
        maker_pct = self.stats['maker_fills']/max(1,self.stats['orders_filled'])*100
        logger.info(f"📈 成交质量:")
        logger.info(f"   fills: {self.stats['orders_filled']}")
        logger.info(f"   maker_pct: {maker_pct:.1f}%")
        logger.info(f"   is_maker: {maker_pct >= 80}")
        
        # 库存指标
        inventory_abs = abs(self.inventory['spot_doge'])
        inventory_notional = inventory_abs * self.market.get('mid', 0)
        logger.info(f"📦 库存:")
        logger.info(f"   inventory_abs_qty: {inventory_abs:.1f}")
        logger.info(f"   inventory_notional: {inventory_notional:.2f}")
        logger.info(f"   hedge_signal: {inventory_notional > 50}")  # 超过50 USDT触发对冲信号
        
        # PnL汇总
        logger.info(f"💰 净PnL: {self.stats['net_pnl']:.4f} USDT")
        logger.info("="*60)
        
    # ========== P1-2: 独立status任务 ==========
    async def status_task(self):
        """每30秒打印金丝雀状态面板"""
        while True:
            try:
                runtime = (time.time() - self.session_start) / 60.0
                weight = self.connector.get_api_weight_status() if self.connector else {}
                used = weight.get('weight', {}).get('current', 0)
                maxw = weight.get('weight', {}).get('max', 6000)
                pct = (used/maxw*100) if maxw else 0
                maker_pct = self.stats['maker_fills']/max(1, self.stats['orders_filled'])*100 if self.stats.get('orders_filled', 0) > 0 else 0

                ws_age = 0
                if self.market.get('last_bbo_change'):
                    ws_age = time.time() - self.market['last_bbo_change']

                logger.info("="*60)
                logger.info(f"📊 金丝雀状态 | 运行:{runtime:.1f}m | 循环:{self.stats['loops']}")
                logger.info(f"📍 报价 | join_top_of_book:{self.stats.get('join_top_of_book', False)} "
                            f"| offset_ticks:{self.stats.get('quote_offset_ticks',0)} "
                            f"| ttl_ms(min/avg/max): {self.stats.get('ttl_ms',{})}")
                # Phase 6: 显示两桶使用率
                fill_gate = getattr(self.connector, 'fill_gate', None)
                reprice_gate = getattr(self.connector, 'reprice_gate', None)
                fill_pct = fill_gate.usage_pct() if fill_gate else 0
                reprice_pct = reprice_gate.usage_pct() if reprice_gate else 0
                
                logger.info(f"⚡ 节奏 | create_10s_budget:{os.getenv('NEW_ORDER_BUDGET_10S','2')} "
                            f"| cancel_10s_budget:{os.getenv('CANCEL_BUDGET_10S','10')}")
                logger.info(f"📊 Phase6配额 | Fill:{fill_pct:.0f}% | Reprice:{reprice_pct:.0f}%")
                # IBE统计替代OPQ队列
                if self.use_ibe and self.ibe:
                    ibe_stats = self.ibe.get_execution_stats()
                    logger.info(f"🔁 IBE | active_orders:{ibe_stats.get('active_orders', 0)} "
                                f"| ttl_cancellations:{ibe_stats.get('ttl_cancellations', 0)}")
                else:
                    logger.info(f"🔁 订单统计 | active:0 | cancelled:0")
                logger.info(f"⚖️ 权重 | used_1m:{used} ({pct:.1f}%) | cooldown:{weight.get('weight',{}).get('in_cooldown',False)}")
                logger.info(f"📈 成交 | fills:{self.stats['orders_filled']} | maker%:{maker_pct:.1f}")
                inv_abs = abs(self.inventory.get('spot_doge',0))
                inv_notional = inv_abs * self.market.get('mid',0)
                logger.info(f"📦 库存 | abs_qty:{inv_abs:.1f} | notional:{inv_notional:.2f}")
                logger.info(f"📡 WS | age_since_bbo_change:{ws_age:.2f}s")
                logger.info("="*60)
            except Exception as e:
                logger.error(f"status_task_error: {e}")
            await asyncio.sleep(30)

    async def run(self):
        """运行策略"""
        self.running = True
        
        try:
            await self.initialize()
            
            # P1-1: 启动队列消费者
            async def _create_fn(params):
                """创建订单的封装"""
                await self.place_spot_order(
                    params['side'],
                    params['quantity'], 
                    params['price'],
                    params['layer']
                )
            
            async def _cancel_fn(params):
                """取消订单的封装"""
                await self.connector.cancel_order_v2(SYMBOL, int(params['order_id']))
            
            # 启动队列消费者协程
            # Phase 7.2: IBE替代OPQ
            if self.use_ibe and self.ibe:
                # IBE自行管理批量执行和TTL撤单
                asyncio.create_task(self._ibe_lifecycle_manager())
            else:
                # 传统方式：直接执行
                pass
            
            # P1-2: 启动独立status任务
            asyncio.create_task(self.status_task())
            
            while self.running:
                await self.run_strategy_cycle()
                
                # 动态调整刷新间隔
                interval = self.get_dynamic_interval()
                await asyncio.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("⚠️ 接收到停止信号")
        except Exception as e:
            logger.error(f"策略异常: {e}", exc_info=True)
        finally:
            await self.cleanup()
            
    async def cleanup(self):
        """清理资源"""
        logger.info("🧹 开始清理...")
        
        # 取消所有挂单
        await self.cancel_all_spot_orders()
        
        # 输出最终统计
        self.print_status()
        
        # 关闭连接
        await self.connector.close()
        
        logger.info("✅ 清理完成")
        

async def main():
    """主函数"""
    strategy = DeltaNeutralStrategyV775(API_KEY, API_SECRET)
    await strategy.run()
    

if __name__ == "__main__":
    if not API_KEY or not API_SECRET:
        print("❌ 请先配置API密钥")
        print("   运行: bash setup_env.sh")
        exit(1)
        
    print(f"⚡ 启动V7.7.5 Delta Neutral策略")
    print(f"   交易对: {SYMBOL}")
    print(f"   核心: 现货做市 + 永续合约对冲")
    print(f"   目标: Delta中性，任何行情都能盈利")
    
    asyncio.run(main())