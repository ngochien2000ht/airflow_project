# Define here the models for your spider middleware
#
# See documentation in:
# https://docs.scrapy.org/en/latest/topics/spider-middleware.html

import os
import random
import requests
from twisted.internet import task
from datetime import datetime
from scrapy import signals
from scrapy.downloadermiddlewares.useragent import UserAgentMiddleware
from fake_useragent import UserAgent
from scrapy.downloadermiddlewares.redirect import RedirectMiddleware


class RandomUserAgentMiddleware(UserAgentMiddleware):
    def __init__(self, user_agent=''):
        self.user_agent = user_agent
        self.ua = UserAgent()

    def process_request(self, request, spider):
        request.headers.setdefault('User-Agent', self.ua.random)

class CustomRedirectMiddleware(RedirectMiddleware):
    def process_response(self, request, response, spider):
        if response.status in [301, 302, 303, 307]:
            redirected_url = response.headers['Location'].decode('utf-8')
            return request.replace(url=redirected_url, dont_filter=True)
        return response

class CompanyScraperSpiderMiddleware:
    # Not all methods need to be defined. If a method is not defined,
    # scrapy acts as if the spider middleware does not modify the
    # passed objects.

    @classmethod
    def from_crawler(cls, crawler):
        # This method is used by Scrapy to create your spiders.
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def process_spider_input(self, response, spider):
        # Called for each response that goes through the spider
        # middleware and into the spider.

        # Should return None or raise an exception.
        return None

    def process_spider_output(self, response, result, spider):
        # Called with the results returned from the Spider, after
        # it has processed the response.

        # Must return an iterable of Request, or item objects.
        for i in result:
            yield i

    def process_spider_exception(self, response, exception, spider):
        # Called when a spider or process_spider_input() method
        # (from other spider middleware) raises an exception.

        # Should return either None or an iterable of Request or item objects.
        pass

    def process_start_requests(self, start_requests, spider):
        # Called with the start requests of the spider, and works
        # similarly to the process_spider_output() method, except
        # that it doesn’t have a response associated.

        # Must return only requests (not items).
        for r in start_requests:
            yield r

    def spider_opened(self, spider):
        spider.logger.info("Spider opened: %s" % spider.name)

class CompanyScraperDownloaderMiddleware:
    # Not all methods need to be defined. If a method is not defined,
    # scrapy acts as if the downloader middleware does not modify the
    # passed objects.

    @classmethod
    def from_crawler(cls, crawler):
        # This method is used by Scrapy to create your spiders.
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def process_request(self, request, spider):
        # Called for each request that goes through the downloader
        # middleware.

        # Must either:
        # - return None: continue processing this request
        # - or return a Response object
        # - or return a Request object
        # - or raise IgnoreRequest: process_exception() methods of
        #   installed downloader middleware will be called
        return None

    def process_response(self, request, response, spider):
        # Called with the response returned from the downloader.

        # Must either;
        # - return a Response object
        # - return a Request object
        # - or raise IgnoreRequest
        return response

    def process_exception(self, request, exception, spider):
        # Called when a download handler or a process_request()
        # (from other downloader middleware) raises an exception.

        # Must either:
        # - return None: continue processing this exception
        # - return a Response object: stops process_exception() chain
        # - return a Request object: stops process_exception() chain
        pass

    def spider_opened(self, spider):
        spider.logger.info("Spider opened: %s" % spider.name)

class WebshareProxyMiddleware:
    def __init__(self, proxy_api_url, update_interval=300, proxy_file_path='proxies.txt'):
        self.proxy_api_url = proxy_api_url
        self.proxies = []
        self.update_interval = update_interval
        self.proxy_file_path = proxy_file_path
        self.last_update = None
        
    @classmethod
    def from_crawler(cls, crawler):
        proxy_api_url = crawler.settings.get('PROXY_API_URL')
        update_interval = crawler.settings.get('PROXY_UPDATE_INTERVAL', 300)
        proxy_file_path = crawler.settings.get('PROXY_FILE_PATH', 'proxies.txt')
        
        middleware = cls(proxy_api_url, update_interval, proxy_file_path)
        crawler.signals.connect(middleware.spider_opened, signal=signals.spider_opened)
        crawler.signals.connect(middleware.spider_closed, signal=signals.spider_closed)
        return middleware

    def get_proxies_from_api(self):
        try:
            response = requests.get(self.proxy_api_url)
            if response.status_code == 200:
                proxy_list = []
                proxy_lines = response.text.strip().split('\n')
                
                for proxy_line in proxy_lines:
                    domain, port, username, password = proxy_line.strip().split(':')
                    formatted_proxy = f'http://{username}:{password}@{domain}:{port}'
                    proxy_list.append(formatted_proxy)
                
                return proxy_list
            else:
                print(f"Failed to get proxies. Status code: {response.status_code}")
                return None
        except Exception as e:
            print(f"Error getting proxies from API: {str(e)}")
            return None

    def get_proxies_from_file(self):
        try:
            if os.path.exists(self.proxy_file_path):
                with open(self.proxy_file_path, 'r') as f:
                    return [line.strip() for line in f if line.strip()]
            return []
        except Exception as e:
            print(f"Error reading proxy file: {str(e)}")
            return []

    def save_proxies_to_file(self, proxies):
        try:
            with open(self.proxy_file_path, 'w') as f:
                for proxy in proxies:
                    f.write(f"{proxy}\n")
        except Exception as e:
            print(f"Error saving proxies to file: {str(e)}")

    def update_proxies(self):
        new_proxies = self.get_proxies_from_api()
        if new_proxies:
            self.proxies = new_proxies
            self.save_proxies_to_file(new_proxies)
            self.last_update = datetime.now()
            print(f"Successfully updated proxies. Total proxies: {len(self.proxies)}")
        else:
            self.proxies = self.get_proxies_from_file()
            print(f"Using proxies from file. Total proxies: {len(self.proxies)}")

    def spider_opened(self, spider):
        self.update_proxies()
        self.task = task.LoopingCall(self.update_proxies)
        self.task.start(self.update_interval)

    def spider_closed(self, spider):
        if hasattr(self, 'task'):
            self.task.stop()

    def get_random_proxy(self):
        if not self.proxies:
            self.update_proxies()
        
        if self.proxies:
            return random.choice(self.proxies)
        return None

    def process_request(self, request, spider):
        proxy = self.get_random_proxy()
        if proxy:
            request.meta['proxy'] = proxy
            print(f"Using proxy: {proxy}")

    def process_response(self, request, response, spider):
        if response.status in [403, 407, 408, 429, 500, 502, 503, 504]:
            print(f"Proxy failed with status {response.status}, retrying with new proxy")
            new_request = request.copy()
            new_request.dont_filter = True
            return new_request
        return response

    def process_exception(self, request, exception, spider):
        print(f"Proxy error: {str(exception)}, retrying with new proxy")
        new_request = request.copy()
        new_request.dont_filter = True
        return new_request