import datetime
import re
import traceback
from threading import Lock
from typing import Optional, Any, List, Dict, Tuple

import pytz
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from app import schemas
from app.chain.download import DownloadChain
from app.core.config import settings
from app.core.context import MediaInfo, TorrentInfo, Context
from app.core.metainfo import MetaInfo
from app.helper.rss import RssHelper
from app.log import logger
from app.plugins import _PluginBase
from app.schemas.types import SystemConfigKey

lock = Lock()


class RssDownloadSkip(_PluginBase):
    # 插件名称
    plugin_name = "RSS 直接下载（跳过识别版）"
    # 插件描述
    plugin_desc = "定时刷新 RSS 报文，匹配规则后直接下载，不检查媒体库是否已存在。支持跳过识别失败。"
    # 插件图标
    plugin_icon = "rss.png"
    # 插件版本
    plugin_version = "1.7.0"
    # 插件作者
    plugin_author = "hbzjwyz"
    # 作者主页
    author_url = "https://github.com/hbzjwyz"
    # 插件配置项ID前缀
    plugin_config_prefix = "rssdownload_skip_"
    # 加载顺序
    plugin_order = 20
    # 可使用的用户级别
    auth_level = 2

    # 私有变量
    _scheduler: Optional[BackgroundScheduler] = None

    # 配置属性
    _enabled: bool = False
    _cron: str = ""
    _notify: bool = False
    _onlyonce: bool = False
    _address: str = ""
    _include: str = ""
    _exclude: str = ""
    _proxy: bool = False
    _filter: bool = False
    _clear: bool = False
    _clearflag: bool = False
    _save_path: str = ""
    _size_range: str = ""
    _clear_downloaded: bool = False
    _clear_downloaded_flag: bool = False
    _skip_recognize: bool = False
    _category: str = ""

    def init_plugin(self, config: dict = None):
        # 停止现有任务
        self.stop_service()

        # 配置
        if config:
            self.__validate_and_fix_config(config=config)
            self._enabled = config.get("enabled")
            self._cron = config.get("cron")
            self._notify = config.get("notify")
            self._onlyonce = config.get("onlyonce")
            self._address = config.get("address")
            self._include = config.get("include")
            self._exclude = config.get("exclude")
            self._proxy = config.get("proxy")
            self._filter = config.get("filter")
            self._clear = config.get("clear")
            self._clear_downloaded = config.get("clear_downloaded")
            self._save_path = config.get("save_path")
            self._size_range = config.get("size_range")
            self._skip_recognize = config.get("skip_recognize", False)
            self._category = config.get("category", "")

        # [RSS下载] 初始化配置快照，用于排查分类未生效问题
        logger.info(
            f"[RSS下载] 插件初始化完成 | enabled={self._enabled} | "
            f"category={'<空>' if not self._category else self._category!r} | "
            f"save_path={'<空>' if not self._save_path else self._save_path!r} | "
            f"skip_recognize={self._skip_recognize} | proxy={self._proxy}"
        )
        if self._category:
            logger.info(
                f"[RSS下载] 分类提示: 已配置下载器分类={self._category!r}, "
                f"请确认 qBittorrent 已开启「自动种子管理」，否则分类会被静默丢弃"
            )
        else:
            logger.info(
                f"[RSS下载] 分类提示: 未配置下载器分类, 将使用 save_path 直接存放, "
                f"qBittorrent 不会自动按分类建目录"
            )

        if self._onlyonce:
            self._scheduler = BackgroundScheduler(timezone=settings.TZ)
            logger.info("RSS 直接下载服务启动，立即运行一次")
            self._scheduler.add_job(
                func=self.check,
                trigger="date",
                run_date=datetime.datetime.now(tz=pytz.timezone(settings.TZ))
                + datetime.timedelta(seconds=3),
            )

            # 启动任务
            if self._scheduler.get_jobs():
                self._scheduler.print_jobs()
                self._scheduler.start()

        if self._onlyonce or self._clear or self._clear_downloaded:
            # 关闭一次性开关
            self._onlyonce = False
            # 记录清理缓存设置
            self._clearflag = self._clear
            self._clear_downloaded_flag = self._clear_downloaded
            # 关闭清理缓存开关
            self._clear = False
            self._clear_downloaded = False
            # 保存设置
            self.__update_config()

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """
        定义远程控制命令
        :return: 命令关键字、事件、描述、附带数据
        """
        pass

    def get_api(self) -> List[Dict[str, Any]]:
        """
        获取插件API
        [{
            "path": "/xx",
            "endpoint": self.xxx,
            "methods": ["GET", "POST"],
            "summary": "API说明"
        }]
        """
        return [
            {
                "path": "/delete_history",
                "endpoint": self.delete_history,
                "methods": ["GET"],
                "summary": "删除 RSS 直接下载历史记录",
            }
        ]

    def get_service(self) -> List[Dict[str, Any]]:
        """
        注册插件公共服务
        [{
            "id": "服务ID",
            "name": "服务名称",
            "trigger": "触发器：cron/interval/date/CronTrigger.from_crontab()",
            "func": self.xxx,
            "kwargs": {} # 定时器参数
        }]
        """
        if self._enabled and self._cron:
            return [
                {
                    "id": "RssDownloadSkip",
                    "name": "RSS 直接下载服务",
                    "trigger": CronTrigger.from_crontab(self._cron),
                    "func": self.check,
                    "kwargs": {},
                }
            ]
        elif self._enabled:
            return [
                {
                    "id": "RssDownloadSkip",
                    "name": "RSS 直接下载服务",
                    "trigger": "interval",
                    "func": self.check,
                    "kwargs": {"minutes": 30},
                }
            ]
        return []

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        """
        拼装插件配置页面，需要返回两块数据：1、页面配置；2、数据结构
        """
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "enabled",
                                            "label": "启用插件",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "notify",
                                            "label": "发送通知",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "onlyonce",
                                            "label": "立即运行一次",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VCronField",
                                        "props": {
                                            "model": "cron",
                                            "label": "执行周期",
                                            "placeholder": "5 位 cron 表达式，留空自动",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "save_path",
                                            "label": "保存目录",
                                            "placeholder": "留空自动",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "address",
                                            "label": "RSS 地址",
                                            "rows": 3,
                                            "placeholder": "每行一个 RSS 地址",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "include",
                                            "label": "包含",
                                            "placeholder": "支持正则表达式",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "exclude",
                                            "label": "排除",
                                            "placeholder": "支持正则表达式",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "size_range",
                                            "label": "种子大小（GB）",
                                            "placeholder": "如：3 或 3-5",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "proxy",
                                            "label": "使用代理服务器",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "filter",
                                            "label": "使用优先级规则",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "clear",
                                            "label": "清理历史记录",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "clear_downloaded",
                                            "label": "重置下载记录",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "skip_recognize",
                                            "label": "跳过识别失败",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "category",
                                            "label": "下载器分类",
                                            "placeholder": "如：电视剧、电影，留空自动",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "notify": True,
            "onlyonce": False,
            "cron": "*/30 * * * *",
            "address": "",
            "include": "",
            "exclude": "",
            "proxy": False,
            "clear": False,
            "clear_downloaded": False,
            "filter": False,
            "save_path": "",
            "size_range": "",
            "skip_recognize": False,
            "category": "",
        }

    def get_page(self) -> List[dict]:
        """
        拼装插件详情页面，需要返回页面配置，同时附带数据
        """
        # 查询同步详情
        historys = self.get_data("history")
        if not historys:
            return [
                {
                    "component": "div",
                    "text": "暂无数据",
                    "props": {
                        "class": "text-center",
                    },
                }
            ]
        # 数据按时间降序排序
        historys = sorted(historys, key=lambda x: x.get("time"), reverse=True)
        # 拼装页面
        contents = []
        for history in historys:
            title = history.get("title")
            poster = history.get("poster")
            mtype = history.get("type")
            time_str = history.get("time")
            contents.append(
                {
                    "component": "VCard",
                    "content": [
                        {
                            "component": "VDialogCloseBtn",
                            "props": {
                                "innerClass": "absolute top-0 right-0",
                            },
                            "events": {
                                "click": {
                                    "api": "plugin/RssDownloadSkip/delete_history",
                                    "method": "get",
                                    "params": {
                                        "key": title,
                                        "apikey": settings.API_TOKEN,
                                    },
                                }
                            },
                        },
                        {
                            "component": "div",
                            "props": {
                                "class": "d-flex justify-space-start flex-nowrap flex-row",
                            },
                            "content": [
                                {
                                    "component": "div",
                                    "content": [
                                        {
                                            "component": "VImg",
                                            "props": {
                                                "src": poster,
                                                "height": 120,
                                                "width": 80,
                                                "aspect-ratio": "2/3",
                                                "class": "object-cover shadow ring-gray-500",
                                                "cover": True,
                                            },
                                        }
                                    ],
                                },
                                {
                                    "component": "div",
                                    "content": [
                                        {
                                            "component": "VCardTitle",
                                            "props": {
                                                "class": "pa-1 pe-5 break-words whitespace-break-spaces"
                                            },
                                            "text": title,
                                        },
                                        {
                                            "component": "VCardText",
                                            "props": {"class": "pa-0 px-2"},
                                            "text": f"类型：{mtype}",
                                        },
                                        {
                                            "component": "VCardText",
                                            "props": {"class": "pa-0 px-2"},
                                            "text": f"时间：{time_str}",
                                        },
                                    ],
                                },
                            ],
                        },
                    ],
                }
            )

        return [
            {
                "component": "div",
                "props": {
                    "class": "grid gap-3 grid-info-card",
                },
                "content": contents,
            }
        ]

    def stop_service(self):
        """
        退出插件
        """
        try:
            if self._scheduler:
                self._scheduler.remove_all_jobs()
                if self._scheduler.running:
                    self._scheduler.shutdown()
                self._scheduler = None
        except Exception as e:
            logger.error("退出插件失败：%s" % str(e))

    def delete_history(self, key: str, apikey: str):
        """
        删除同步历史记录
        """
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False, message="API 密钥错误")
        # 历史记录
        historys = self.get_data("history")
        if not historys:
            return schemas.Response(success=False, message="未找到历史记录")
        # 删除指定记录
        historys = [h for h in historys if h.get("title") != key]
        self.save_data("history", historys)
        return schemas.Response(success=True, message="删除成功")

    def __update_config(self):
        """
        更新设置
        """
        self.update_config(
            {
                "enabled": self._enabled,
                "notify": self._notify,
                "onlyonce": self._onlyonce,
                "cron": self._cron,
                "address": self._address,
                "include": self._include,
                "exclude": self._exclude,
                "proxy": self._proxy,
                "clear": self._clear,
                "clear_downloaded": self._clear_downloaded,
                "filter": self._filter,
                "save_path": self._save_path,
                "size_range": self._size_range,
                "skip_recognize": self._skip_recognize,
            }
        )

    def check(self):
        """
        定时刷新 RSS，匹配后直接下载
        """
        if not self._address:
            return
        # [RSS下载] 每次执行打印分类配置状态，方便对照
        logger.info(
            f"[RSS下载] check() 启动 | category={'<空>' if not self._category else self._category!r} | "
            f"save_path={'<空>' if not self._save_path else self._save_path!r}"
        )
        # 读取历史记录
        if self._clearflag:
            history = []
        else:
            history: List[dict] = self.get_data("history") or []
        if self._clear_downloaded_flag:
            downloaded = set()
        else:
            downloaded: set = set(self.get_data("downloaded") or [])
        downloadchain = DownloadChain()
        for url in self._address.split("\n"):
            # 处理每一个 RSS 链接
            if not url.strip():
                continue
            url = url.strip()
            logger.info(f"开始刷新 RSS：{url} ...")
            results = RssHelper().parse(url, proxy=self._proxy, ua=settings.USER_AGENT)
            if not results:
                logger.warning(f"未获取到 RSS 数据：{url}")
                continue
            # 过滤规则
            filter_groups = self.systemconfig.get(
                SystemConfigKey.SubscribeFilterRuleGroups
            )
            # 解析数据
            for result in results:
                try:
                    title = result.get("title")
                    description = result.get("description")
                    enclosure = result.get("enclosure")
                    link = result.get("link")
                    size = result.get("size")
                    pubdate: datetime.datetime = result.get("pubdate")
                    # 检查是否处理过（按 enclosure 去重）
                    if not title or not enclosure:
                        continue
                    if enclosure in downloaded:
                        continue
                    # 检查包含规则
                    if self._include and not re.search(
                        r"%s" % self._include, f"{title} {description}", re.IGNORECASE
                    ):
                        logger.info(f"{title} - {description} 不符合包含规则")
                        continue
                    # 检查排除规则
                    if self._exclude and re.search(
                        r"%s" % self._exclude, f"{title} {description}", re.IGNORECASE
                    ):
                        logger.info(f"{title} - {description} 不符合排除规则")
                        continue
                    # 检查种子大小
                    if self._size_range:
                        sizes = [
                            float(_size) * 1024**3
                            for _size in self._size_range.split("-")
                        ]
                        if len(sizes) == 1 and float(size) < sizes[0]:
                            logger.info(f"{title} - 种子大小不符合条件")
                            continue
                        elif len(sizes) > 1 and not sizes[0] <= float(size) <= sizes[1]:
                            logger.info(f"{title} - 种子大小不在指定范围")
                            continue
                    # 识别媒体信息
                    meta = MetaInfo(title=title, subtitle=description)
                    if not meta.name:
                        logger.warn(f"{title} 未识别到有效数据")
                        continue
                    mediainfo: MediaInfo = self.chain.recognize_media(meta=meta)
                    if not mediainfo:
                        logger.warn(f"未识别到媒体信息，标题：{title}")
                        if self._skip_recognize:
                            # 跳过识别：用标题造一个临时 MediaInfo，直接下载入库
                            logger.info(f"跳过识别，使用标题作为媒体信息：{title}")
                            mediainfo = MediaInfo(
                                title=title,
                                type=None,
                                year=None,
                                tmdb_id=None,
                                imdb_id=None,
                                overview=description or "",
                                vote_count=None,
                                vote_average=None,
                            )
                        else:
                            continue
                    # 种子
                    torrentinfo = TorrentInfo(
                        title=title,
                        description=description,
                        enclosure=enclosure,
                        page_url=link,
                        size=size,
                        pubdate=pubdate.strftime("%Y-%m-%d %H:%M:%S")
                        if pubdate
                        else None,
                        site_proxy=self._proxy,
                    )
                    # 过滤种子
                    if self._filter:
                        result = self.chain.filter_torrents(
                            rule_groups=filter_groups,
                            torrent_list=[torrentinfo],
                            mediainfo=mediainfo,
                        )
                        if not result:
                            logger.info(f"{title} {description} 不匹配过滤规则")
                            continue

                    # [RSS下载] 条目处理日志 —— 进入下载链前的完整状态
                    logger.info(
                        f"[RSS下载] 准备下载 | title={title!r} | "
                        f"enclosure={torrentinfo.enclosure[:60]}... | "
                        f"mediainfo.category={'<未设置>' if not getattr(mediainfo, 'category', None) else mediainfo.category!r} | "
                        f"配置的 _category={'<空>' if not self._category else self._category!r}"
                    )

                    # [RSS下载] 分类写入验证
                    before_category = getattr(mediainfo, 'category', None)
                    if self._category:
                        mediainfo.set_category(self._category)
                        after_category = getattr(mediainfo, 'category', None)
                        logger.info(
                            f"[RSS下载] set_category() 写入 | "
                            f"before={'<未设置>' if not before_category else before_category!r} | "
                            f"after={'<未设置>' if not after_category else after_category!r} | "
                            f"期望={self._category!r} | "
                            f"{'OK' if after_category == self._category else '⚠ 写入异常！'}"
                        )
                    else:
                        logger.info(
                            f"[RSS下载] 跳过 set_category() | 未配置下载器分类 | "
                            f"mediainfo.category={'<未设置>' if not before_category else before_category!r}"
                        )

                    # [RSS下载] 下载链调用前最终值快照
                    final_category = getattr(mediainfo, 'category', None)
                    logger.info(
                        f"[RSS下载] download_single 调用前 | "
                        f"Context.media_info.category={'<未设置>' if not final_category else final_category!r} | "
                        f"save_path={'<空>' if not self._save_path else self._save_path!r} | "
                        f"site={getattr(torrentinfo, 'site_name', None) or '<未知>'} | "
                        f"size={size or 0}"
                    )

                    # [RSS下载] 关键提示：qB 自动种子管理开关
                    if final_category and not self._save_path:
                        logger.info(
                            f"[RSS下载] ➜ 本次下载走【分类 + qB AutoTMM】路径，qB 会按分类自动建目录"
                        )
                    elif final_category and self._save_path:
                        logger.info(
                            f"[RSS下载] ➜ 同时传了 category 和 save_path，AutoTMM 开启时 qB 会忽略 save_path"
                        )
                    elif not final_category and self._save_path:
                        logger.info(
                            f"[RSS下载] ➜ 本次下载走【save_path 直存】路径，qB 分类为空"
                        )
                    else:
                        logger.warning(
                            f"[RSS下载] ⚠ category 和 save_path 都为空，下载位置取决于 qB 默认配置！"
                        )

                    # 直接下载，不检查媒体库是否已存在
                    result = downloadchain.download_single(
                        context=Context(
                            meta_info=meta,
                            media_info=mediainfo,
                            torrent_info=torrentinfo,
                        ),
                        save_path=self._save_path,
                        username="RSS 直接下载",
                    )
                    if not result:
                        logger.error(f"[RSS下载] {title} 下载失败")
                        continue

                    # [RSS下载] 下载成功日志（download_single 返回 hash_string 时）
                    logger.info(
                        f"[RSS下载] 下载请求已提交 | title={title!r} | "
                        f"result={result!r} | "
                        f"最终 category={'<未设置>' if not final_category else final_category!r}"
                    )
                    if final_category:
                        logger.info(
                            f"[RSS下载] 请去 qBittorrent 验证：该任务的「分类」列是否为 {final_category!r}、"
                            f"「自动种子管理」是否开启；若分类为「未分类」，说明 qB 端 AutoTMM 未开"
                        )

                    # 记录已下载（去重用）
                    downloaded.add(enclosure)
                    # 存储历史记录
                    history.append(
                        {
                            "title": f"{mediainfo.title} {meta.season}",
                            "key": f"{title}",
                            "type": mediainfo.type.value if mediainfo.type else "未知",
                            "year": mediainfo.year,
                            "poster": mediainfo.get_poster_image(),
                            "overview": mediainfo.overview,
                            "tmdbid": mediainfo.tmdb_id,
                            "time": datetime.datetime.now().strftime(
                                "%Y-%m-%d %H:%M:%S"
                            ),
                        }
                    )
                except Exception as err:
                    logger.error(
                        f"刷新 RSS 数据出错：{str(err)} - {traceback.format_exc()}"
                    )
            logger.info(f"RSS {url} 刷新完成")
        # 保存历史记录
        self.save_data("history", history)
        self.save_data("downloaded", list(downloaded))
        # 缓存只清理一次
        self._clearflag = False
        self._clear_downloaded_flag = False

    def __log_and_notify_error(self, message):
        """
        记录错误日志并发送系统通知
        """
        logger.error(message)
        self.systemmessage.put(message, title="RSS 直接下载")

    def __validate_and_fix_config(self, config: dict = None) -> bool:
        """
        检查并修正配置值
        """
        size_range = config.get("size_range")
        if size_range and not self.__is_number_or_range(str(size_range)):
            self.__log_and_notify_error(
                f"RSS 直接下载出错，种子大小设置错误：{size_range}"
            )
            config["size_range"] = None
            return False
        return True

    @staticmethod
    def __is_number_or_range(value):
        """
        检查字符串是否表示单个数字或数字范围（如 '5', '5.5', '5-10' 或 '5.5-10.2'）
        """
        return bool(re.match(r"^\d+(\.\d+)?(-\d+(\.\d+)?)?$", value))