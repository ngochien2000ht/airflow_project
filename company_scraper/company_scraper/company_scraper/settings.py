# Scrapy settings for company_scraper project
import os
from dotenv import load_dotenv
from datetime import datetime, timedelta
# For simplicity, this file contains only settings considered important or
# commonly used. You can find more settings consulting the documentation:
#
#     https://docs.scrapy.org/en/latest/topics/settings.html
#     https://docs.scrapy.org/en/latest/topics/downloader-middleware.html
#     https://docs.scrapy.org/en/latest/topics/spider-middleware.html

BOT_NAME = "company_scraper"

SPIDER_MODULES = ["company_scraper.spiders"]
NEWSPIDER_MODULE = "company_scraper.spiders"


# Crawl responsibly by identifying yourself (and your website) on the user-agent
# USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
           
# Obey robots.txt rules
ROBOTSTXT_OBEY = False

# Configure maximum concurrent requests performed by Scrapy (default: 16)
CONCURRENT_REQUESTS = 32

# Configure a delay for requests for the same website (default: 0)
RANDOMIZE_DOWNLOAD_DELAY = True

# Configure a delay for requests for the same website (default: 0)
# See https://docs.scrapy.org/en/latest/topics/settings.html#download-delay
# See also autothrottle settings and docs
# RANDOMIZE_DOWNLOAD_DELAY = True
# The download delay setting will honor only one of:
CONCURRENT_REQUESTS_PER_DOMAIN = 16
CONCURRENT_REQUESTS_PER_IP = 16

# Disable cookies (enabled by default)
COOKIES_ENABLED = False

# Disable Telnet Console (enabled by default)
TELNETCONSOLE_ENABLED = False

# Override the default request headers:
#DEFAULT_REQUEST_HEADERS = {
#    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
#    "Accept-Language": "en",
#}

# Enable or disable spider middlewares
# See https://docs.scrapy.org/en/latest/topics/spider-middleware.html
#SPIDER_MIDDLEWARES = {
#    "company_scraper.middlewares.CompanyScraperSpiderMiddleware": 543,
#}

# Enable or disable downloader middlewares

# See https://docs.scrapy.org/en/latest/topics/downloader-middleware.html
# DOWNLOADER_MIDDLEWARES = {
#     # "company_scraper.middlewares.CompanyScraperDownloaderMiddleware": 543,
#     'company_scraper.middlewares.RandomUserAgentMiddleware': 400,
#     'company_scraper.middlewares.RotateProxyMiddleware': 300,
#     'scrapy.downloadermiddlewares.httpproxy.HttpProxyMiddleware': 350,
#     'scrapy.downloadermiddlewares.useragent.UserAgentMiddleware': None,
# }

# Enable or disable extensions
# See https://docs.scrapy.org/en/latest/topics/extensions.html
#EXTENSIONS = {
#    "scrapy.extensions.telnet.TelnetConsole": None,
#}

# Configure item pipelines
# See https://docs.scrapy.org/en/latest/topics/item-pipeline.html
# ITEM_PIPELINES = {
#    "company_scraper.pipelines.CompanyScraperPipeline": 500,
# }

# Enable and configure the AutoThrottle extension (disabled by default)
# See https://docs.scrapy.org/en/latest/topics/autothrottle.html
AUTOTHROTTLE_ENABLED = True
# The initial download delay
AUTOTHROTTLE_START_DELAY = 5
# The maximum download delay to be set in case of high latencies
AUTOTHROTTLE_MAX_DELAY = 60
# The average number of requests Scrapy should be sending in parallel to
# each remote server
#AUTOTHROTTLE_TARGET_CONCURRENCY = 1.0
# Enable showing throttling stats for every response received:
#AUTOTHROTTLE_DEBUG = False

# Enable and configure HTTP caching (disabled by default)
# See https://docs.scrapy.org/en/latest/topics/downloader-middleware.html#httpcache-middleware-settings
#HTTPCACHE_ENABLED = True
#HTTPCACHE_EXPIRATION_SECS = 0
#HTTPCACHE_DIR = "httpcache"
#HTTPCACHE_IGNORE_HTTP_CODES = []
#HTTPCACHE_STORAGE = "scrapy.extensions.httpcache.FilesystemCacheStorage"

# Set settings whose default value is deprecated to a future-proof value
TWISTED_REACTOR = "twisted.internet.asyncioreactor.AsyncioSelectorReactor"
FEED_EXPORT_ENCODING = "utf-8"
yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
FEEDS = {
    'output/raw/%(name)s_{}.csv'.format(yesterday): {
        'format': 'csv',
        'encoding': 'utf-8',
        'store_empty': False,
        'fields': None,
        'item_export_kwargs': {
            'include_headers_line': True,
        },
    },
}

# # Logs settings
# log_directory = 'logs'
# if not os.path.exists(log_directory):
#     os.makedirs(log_directory)

# Retry settings


# Cho phép chuyển hướng
# REDIRECT_ENABLED = True
# REDIRECT_MAX_TIMES = 5  # Tăng số lần chuyển hướng tối đa



# # Proxy setting
# ROTATING_PROXY_LIST_PATH= '../proxies.txt'
# DOWNLOADER_MIDDLEWARES= {
#     'scrapy_splash.SplashCookiesMiddleware': 723,
#     'scrapy_splash.SplashMiddleware': 725,
#     'scrapy.downloadermiddlewares.httpcompression.HttpCompressionMiddleware': 810,
#     'scrapy.downloadermiddlewares.redirect.RedirectMiddleware': 600,
#     'company_scraper.middlewares.RandomUserAgentMiddleware': 400,
#     'rotating_proxies.middlewares.RotatingProxyMiddleware': 350,
#     'rotating_proxies.middlewares.BanDetectionMiddleware': 360,
# }
# ROTATING_PROXY_BACKOFF_BASE = 300
# ROTATING_PROXY_CLOSE_SPIDER = False
# DOWNLOAD_TIMEOUT = 30

# # Thêm Splash vào cài đặt
# SPLASH_URL = 'http://localhost:8050'

# DOWNLOADER_MIDDLEWARES = {
#     'scrapy_splash.SplashCookiesMiddleware': 723,
#     'scrapy_splash.SplashMiddleware': 725,
#     'scrapy.downloadermiddlewares.httpcompression.HttpCompressionMiddleware': 810,
# }

# SPIDER_MIDDLEWARES = {
#     'scrapy_splash.SplashDeduplicateArgsMiddleware': 100,
# }

# DUPEFILTER_CLASS = 'scrapy_splash.SplashAwareDupeFilter'

# PROXY_API_URL = 'https://proxy.webshare.io/api/v2/proxy/list/download/swycniggrsxbkqvbxtjudukovqupdracdlygrxyp/-/any/username/direct/-/'

# # Đường dẫn file lưu proxy
# PROXY_UPDATE_INTERVAL = 300
# PROXY_FILE_PATH = './proxies.txt'

load_dotenv()  # Tải các biến môi trường từ file .env

PROXY_API_URL = os.getenv("API_PROXY")
