"""
    数据读入，获取，处理相关的抽象类
    编写日期：2026-08-01
    版本：1.0
"""

import akshare
import numpy
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import List, Optional
from loguru import logger

class DataSourceType(str,Enum):
    AKSHARE = "akshare"
    TUSHARE="tushare"
    EASTMONEY="eastmoney"
    MOCK="mock"
@dataclass
class DataSourceConfig:
    #数据源配置
    type:DataSourceType
    priority:int=1
    timeout:int=30
    retry:int=3
    enabled:bool=True
class DataSource(ABC):
    """数据源抽象类"""
    def __init__(self,config:DataSourceConfig):
        self.config=config,
        self.stats={
            "success":0,
            "failure":0,
            "last_success":None,
            "last_failure":None,
            "last_error":None
        }
    @abstractmethod
    def get_stock_basic(self):
        """获取股票信息"""
        pass

    @abstractmethod
    def get_daily(self,ts_code:str,start_date:str,end_date:str):
        """获取股票日线数据"""
        pass
    @abstractmethod
    def get_industry(self):
        """获取行业信息"""
        pass
    @abstractmethod
    def get_trade_calendar(self,start_date:str,end_date:str):
        """获取交易日历"""
        pass
    def record_success(self):
        """记录数据获取的成功"""
        self.stats["success"]+=1
        self.stats["last_success"]=datetime.now()
    def record_failure(self,error:str):
        """记录数据获取的失败"""
        self.stats["failure"]+=1
        self.stats["last_failure"]=datetime.now()
        self.stats["last_error"]=error
        logger.error(f"[{self.config.type}] 数据接口获取失败: {error}")
    def get_health(self):
        """获取数据源健康状态"""
        total=self.stats["success"]+self.stats["failure"]
        success_rate=self.stats["success"]/total if total>0 else 0
        return {
            **self.stats,
            "success_rate":success_rate,
            "is_heathy":success_rate>0.8 or total<10,
        }