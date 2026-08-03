"""
    把数据获取流程固化，这部分不用LLM工作，防止不稳定和出错
    编写日期：2026-08-01
    版本：1.0
    目标：通用数据获取部分，主要是几个金融数据接口以及爬虫
"""
from __future__ import annotations
import os
import re
import time
import sqlite3
import random
from pathlib import Path
from datetime import datetime,timedelta
from typing import List,Dict,Optional,Tuple,Type
import akshare as ak
import pandas as pd
from loguru import logger
from tenacity import retry,stop_after_attempt,wait_exponential

#使用抽象类（data_abstract_part.py里定义的三个抽象类）
from data_abstract_part import DataSource,DataSourceConfig,DataSourceType
def get_last_trade_date(
    today:Optional[datetime]=None,
):
    today=today or datetime.now()
    #使用akshare交易日历
    try:
        cal=ak.tool_trade_date_hist_sina()
        cal["trade_date"]=pd.to_datetime(cal["trade_date"])
        #获取最近的交易日
        last_trade_day=cal[cal["trade_date"]<=pd.to_datetime(today)]
        if last_trade_day.empty:
            last_trade_day=cal
        dates=sorted(last_trade_day["trade_date"].unique(),reverse=True)
        if not dates:
            raise ValueError("交易日历为空,没法获取最近交易日")
        return dates[0].strftime("%Y-%m-%d")
    except Exception as e:
        logger.warning(f"akshare交易日历失败({e})，降级到weekday判断")
    #
    d=today
    #周末回退
    while d.weekday()>=5:
        d-=timedelta(days=1)
    return d.strftime("%Y-%m-%d")

def get_end_date():
    """获取结束日期"""
    override=os.getenv("FA_END_DATE","").strip()
    if override:
        return override
    return get_last_trade_date()
DEFAULT_START_DATE="2007-01-03"
DEFAULT_END_DATE=get_end_date()
DEFAULT_BATCH_STOCK=50
DEFAULT_STOCK_DELAY=0.7
DEFAULT_BATCH_INDUSTRY=50
DEFAULT_INDUSTRY_DELAY=1
default_timeout=30
default_retry=5
default_qps=0.2

#数据目录
PROJECT_ROOT=Path(__file__).resolve().parent.parent
DATA_DIR=PROJECT_ROOT/"data"
PARQUET_DIR=DATA_DIR/"parquet"/"daily"
INDUSTRY_DIR=DATA_DIR/"parquet"/"industry"
DB_PATH=DATA_DIR/"factor_agent.db"
META_DIR=DATA_DIR/"meta"

#异常部分
class Fetcherror(Exception):
    """数据获取异常"""
    pass
class SourceUnavailable(Exception):
    """数据源不可用异常"""
    pass
class RateLimitExceeded(Exception):
    """数据源请求过于频繁异常"""
    pass


DAILY_RENAME_MAP={
    "日期":"trade_date",
    "开盘价":"open",
    "最高价":"high",
    "最低价":"low",
    "收盘价":"close",
    "成交量":"vol",
    "成交额":"amount",
    "涨跌幅":"pct_chg",
    "涨跌额":"change",
    "换手率":"turnover_rate",
}
numeric_cols=["open","close","high","low","vol","amount","pct_chg","change","turnover_rate"]
standard_daily_cols=["ts_code","trade_date","open","high","low","close","vol","amount","pct_chg","change","turnover_rate"]

def _normalize_daily(df,ts_code):
    """标准化日线数据，做相关清洗"""
    if df is None or df.empty:
        return pd.DataFrame()
    df=df.rename(columns={k:v for k,v in DAILY_RENAME_MAP.items() if k in df.columns})
    df["ts_code"]=ts_code
    if "trade_date" in df.columns:
        df["trade_date"]=pd.to_datetime(df["trade_date"],errors="coerce")
        df=df.dropna(subset=["trade_date"])
    for c in numeric_cols:
        if c in df.columns:
            df[c]=pd.to_numeric(df[c],errors="coerce")
    cols=[c for c in standard_daily_cols if c in df.columns]
    return df[cols].sort_values("trade_date").reset_index(drop=True)
def add_market_suffix(code):
    if not isinstance(code,str):
        code=str(code)
    if "." in code:
        return code
    code=code.zfill(6)
    #60/80/90 沪主板&&科创&B股;00/30 深主板&创业板;68 科创板
    if code.startswith(("60","68","80","90","11","13")):
        return f"{code}.SH"
    if code.startswith(("8","43","92")):
        return f"{code}.BJ"
    return f"{code}.SZ"
def ts_to_ak_symbol(ts_code):
    """tushare读入股票编号转换为akshare股票编号"""
    code,market=ts_code.split(".")
    if market=="SH":
        return f"sh{code}"
    if market=="SZ":
        return f"sz{code}"
    return f"bj{code}"
def ts_to_em_secid(ts_code):
    code,market=ts_code.split(".")
    if market =="SH":
        return f"1.{code}"
    if market =="BJ":
        return f"0.{code}"
    return f"0.{code}"
class RateLimiter:
    def __init__(self,qps):
        self.min_interval=1.0/max(qps,0.01)
        self.last_call=0.0
        self.consecutive_fail=0
    def wait(self):
        elapsed=time.time()-self.last_call
        sleep_for =self.min_interval*(1+self.consecutive_fail)-elapsed
        if sleep_for>0:
            time.sleep(sleep_for)
        self.last_call=time.time()
    def on_success(self):
        self.consecutive_fail=max(0,self.consecutive_fail-1)
    def on_fail(self):
        self.consecutive_fail=min(self.consecutive_fail+1,6)

class ProgressTracker:
    """SQLite进度表(断点续传用)"""
    def __init__(self,db_path):
        self.db_path=db_path
        db_path.parent.mkdir(parents=True,exist_ok=True)
        self.__init()
    def __init(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.executescript("""
            CREATE TABLE IF NOT EXISTS fetch_progress (
                task_key TEXT PRIMARY KEY,
                task_type TEXT NOT NULL,
                target_id TEXT NOT NULL,
                extra TEXT,
                status TEXT DEFAULT 'pending',
                rows INTEGER DEFAULT 0,
                error TEXT,
                started_at TIMESTAMP,
                finished_at TIMESTAMP   
            );
            CREATE INDEX IF NOT EXISTS idx_progress_TYPE
                ON fetch_progress (task_type,status);
            """)
    def is_done(self,task_key:str)->bool:
        with sqlite3.connect(self.db_path) as conn:
            cur=conn.execute("SELECT status FROM fetch_progress WHERE task_key=?",(task_key,))
            row=cur.fetchone()
            return row is not None and row[0]=="done"
    def mark_done(self,task_key,task_type,target_id,rows):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
            INSERT INTO fetch_progress (task_key,task_type,target_id,status,rows,finished_at)
            VALUES (?,?,?,?,?,?)
            ON CONFLICT(task_key) DO UPDATE SET
                status=excluded.status,
                rows=excluded.rows,
                finished_at=excluded.finished_at
            """,(task_key,task_type,target_id,"done",rows))
    def mark_failed(self,task_key,error):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
            UPDATE fetch_progress
            SET status='failed',error=?,finished_at=CURRENT_TIMESTAMP
            WHERE task_key=?
""",(error,task_key))
    def get_failed(self):
        with sqlite3.connect(self.db_path) as conn:
            return [r[0] for r in conn.execute(
                "SELECT task_key FROM fetch_progress WHERE status='failed'"
            ).fetchall()]
    def summary(self):
        with sqlite3.connect(self.db_path)as conn:
            rows=conn.execute("""
                    SELECT task_type,status,COUNT(*) FROM fetch_progress
                    GROUP BY task_type,status
            """).fetchall()
        out:Dict[str,Dict[str,int]]={}
        for task_type,status,cnt in rows:
            out.setdefault(task_type,{})[status]=cnt
        return out


#数据源实现

class AkshareSource(DataSource):
    """akshare数据接口"""
    def __init__(self,timeout,retry,priority):
        super().__init__(DataSourceConfig(type=DataSourceType.AKSHARE,timeout=timeout,retry=retry,priority=priority,enabled=True))
        try:
            import akshare as ak
            self.ak=ak
            self._available=False
            logger.info("AkshareSource初始化成功(priority={priority})")
        except ImportError:
            self._available=False
            logger.warning("akshare未安装，pip install akshare")
    def get_stock_basic(self):
        """获取股票基本信息"""
        if not self._available:
            raise SourceUnavailable("akshare不可用")
        try:
            df=self.ak.stock_info_a_code_name()
            df=df.rename(columns={"code":"ts_code","name":"name"})
            df["ts_code"]=df["ts_code"].apply(add_market_suffix)
            self.record_success()
            return df
        except Exception as e:
            self.record_failure(str(e))
            raise
    def get_daily(self,ts_code:str,start_date:str,end_date:str):
        """获取股票日线数据"""
        if not self._available:
            raise SourceUnavailable("akshare不可用")
        try:
            sym=ts_to_ak_symbol(ts_code)
            df=self.ak.stock_zh_a_daily(
                symbol=sym,
                start_date=start_date.replace("-",""),
                end_date=end_date.replace("-",""),
                period="daily",
                adjust="qfq"
            )
            df=_normalize_daily(df,ts_code)
            self.record_success()
            return df
        except Exception as e:
            self.record_failure(str(e))
            raise
    def get_industry(self):
        if not self._available:
            raise SourceUnavailable("akshare不可用")
        try:
            df=self.ak.stock_board_industry_name_em()
            df=df.rename(columns={"板块名称":"industry_name","板块代码":"industry_code"})
            df["industry_source"]="em_industry"
            self.record_success()
            return df
        except Exception as e:
            self.record_failure(str(e))
            raise
    def get_trade_calendar(self,start_date,end_date):
        if not self._available:
            raise SourceUnavailable("akshare不可用")
        try:
            df=self.ak.tool_trade_date_hist_sina()
            df["trade_date"]=pd.to_datetime(df["trade_date"])
            df=df[(df["trade_date"]>=pd.to_datetime(start_date)) & (df["trade_date"]<=pd.to_datetime(end_date))]
            self.record_success()
            return df.reset_index(drop=True)
        except Exception as e:
            self.record_failure(str(e))
            raise
    def get_sw_industry_list(self):
        """获取申万行业列表"""
        if not self._available:
            raise SourceUnavailable("akshare不可用")
        try:
            try:
                df=self.ak.sw_index_third_info()
                df['level']="L3"
            except Exception:
                df=self.ak.sw_index_second_info()
                df['level']="L2"
            self.record_success()
            return df
        except Exception as e:
            self.record_failure(str(e))
            raise
    def get_sw_industry_stocks(self,industry_code:str):
        """获取申万行业成分股"""
        if not self._available:
            raise SourceUnavailable("akshare不可用")
        try:
            df=self.ak.sw_index_third_cons(symbol=industry_code)
            self.record_success()
            return df
        except Exception as e:
            self.record_failure(str(e))
            raise
    def get_industry_daily_em(self,industry_name,start_date,end_date):
        if not self._available:
            raise SourceUnavailable("akshare不可用")
        try:
            df=self.ak.stock_board_industry_hist_em(
                symbol=industry_name,period='日K',
                start_date=start_date.replace("-",""),
                end_date=end_date.replace("-",""),
                adjust='qfq',
            )
            df=_normalize_daily(df,ts_code=f"IND_EM_{industry_name}")
            df['industry_name']=industry_name
            self.record_success()
            return df
        except Exception as e:
            self.record_failure(str(e))
            raise
    def get_industry_stocks_em(self,industry_name):
        if not self._available:
            raise SourceUnavailable("akshare不可用")
        try:
            df=self.ak.stock_board_industry_cons_em(symbol=industry_name)
            self.record_success()
            return df
        except Exception as e:
            self.record_failure(str(e))
            raise
class TushareSource(DataSource):
    """tushare数据接口"""
    def __init__(self,token:str,timeout:int,retry:int,priority:int=2):
        super().__init__(DataSourceConfig(type=DataSourceType.TUSHARE,timeout=timeout,retry=retry,priority=priority,enabled=bool(token)))
        self.token=token or os.getenv("TUSHARE_TOKEN","")
        self._available=bool(self.token)
        if self.token:
            try:
                import tushare as ts
                ts.set_token(self.token)
                self.pro=ts.pro_api()
                self._available=True
                logger.info(f"TushareSource初始化成功(priority={priority})")
            except Exception as e:
                self._available=False
                logger.warning(f"TushareSource初始化失败: {e}")
        else:
            logger.info("TushareSource初始化失败: 未提供token")
    def get_stock_basic(self):
        if not self._available:
            raise SourceUnavailable("tushare不可用")
        try:
            df=self.pro.stock_basic(
                list_status='L',
                fields='ts_code,symbol,name,industry,list_date,delist_date,is_hs',
            )
            self.record_success()
            return df
        except Exception as e:
            self.record_failure(str(e))
            raise
    def get_daily(self,ts_code:str,start_date:str,end_date:str):
        if not self._available:
            raise SourceUnavailable("tushare不可用")
        try:
            df=self.pro.daily(
                ts_code=ts_code,
                start_date=start_date.replace("-",""),
                end_date=end_date.replace("-",""),
            )
            if "trade_date" in df.columns:
                df["trade_date"]=pd.to_datetime(df["trade_date"],format="%Y%m%d",errors="coerce")
            df=_normalize_daily(df,ts_code)
            self.record_success()
            return df
        except Exception as e:
            self.record_failure(str(e))
            raise
    def get_industry(self):
        if not self._available:
            raise SourceUnavailable("tushare不可用")
        try:
            df_l1=self.pro.index_classify
            self.record_success()
            return df
        except Exception as e:
            self.record_failure(str(e))
            raise