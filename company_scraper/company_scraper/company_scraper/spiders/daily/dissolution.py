import scrapy
from scrapy_splash import SplashRequest
from datetime import datetime, timedelta
import pandas as pd
import os
from scrapy.utils.deprecate import ScrapyDeprecationWarning
import warnings
warnings.filterwarnings("ignore", category=ScrapyDeprecationWarning)

class DataSpider(scrapy.Spider):
    name = 'dissolution'
    domain = ['bocaodientu.dkkd.gov.vn']
    start_urls = ['https://bocaodientu.dkkd.gov.vn/egazette/Forms/Egazette/DefaultAnnouncements.aspx']
    max_pages = 25
    csv_path = './company_scraper/output/processed'
    yesterday = datetime.now().date() - timedelta(days=1)
    batch_size = 100  

    custom_settings = {
        'DUPEFILTER_CLASS': 'scrapy.dupefilters.BaseDupeFilter',
        'SPLASH_URL': 'http://localhost:8050',
        'SPIDER_MIDDLEWARES': {
            'scrapy_splash.SplashDeduplicateArgsMiddleware': 100,
        },
        'DOWNLOADER_MIDDLEWARES' : {
            'scrapy_splash.SplashCookiesMiddleware': 723,
            'scrapy_splash.SplashMiddleware': 725,
            'scrapy.downloadermiddlewares.httpcompression.HttpCompressionMiddleware': 810,
        },
        'DUPEFILTER_CLASS' : 'scrapy_splash.SplashAwareDupeFilter',

        
        'COOKIES_ENABLED': True,
        'DOWNLOAD_TIMEOUT': 180,
        
    }

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.batch_data = [] 
        os.makedirs(self.csv_path, exist_ok=True) 
        self.logger.info(f"Initialized spider with csv_path: {self.csv_path}")

    def start_requests(self):
        self.logger.info("Starting requests to Splash")
        initial_script = """
        function main(splash, args)
            splash:init_cookies(args.cookies)
            splash:set_user_agent(args.ua)
            
            -- Set up headers to appear more like a real browser
            splash:set_custom_headers({
                ["Accept"] = "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
                ["Accept-Language"] = "en-US,en;q=0.5",
                ["Accept-Encoding"] = "gzip, deflate, br",
                ["Connection"] = "keep-alive",
                ["Upgrade-Insecure-Requests"] = "1",
                ["Sec-Fetch-Dest"] = "document",
                ["Sec-Fetch-Mode"] = "navigate",
                ["Sec-Fetch-Site"] = "none",
                ["Sec-Fetch-User"] = "?1",
                ["Cache-Control"] = "max-age=0"
            })
            
            -- Enable private mode to avoid caching
            splash.private_mode_enabled = true
            
            -- Add some randomization to appear more human-like
            local wait_time = math.random(2, 5)
            
            assert(splash:go(args.url))
            splash:wait(wait_time)
            
            -- Simulate human-like scrolling
            splash:runjs([[
                function scrollDown() {
                    window.scrollBy(0, Math.floor(Math.random() * 100) + 50);
                }
                for (let i = 0; i < 5; i++) {
                    setTimeout(scrollDown, i * 200);
                }
            ]])
            splash:wait(1)
            
            splash:runjs("__doPostBack('ctl00$C$RptProdGroups$ctl05$LnkActiveAnnType','')")
            splash:wait(wait_time)
            
            return {html=splash:html(), cookies=splash:get_cookies()}
        end
        """

        ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
        for url in self.start_urls:
            yield SplashRequest(
                url=url,
                callback=self.parse_initial,
                endpoint='execute',
                args={
                    'lua_source': initial_script, 
                    'wait': 5, 
                    'ua': ua,
                    'timeout': 90,
                    'resource_timeout': 20
                },
                dont_filter=True,
            )

    def parse_initial(self, response):
        self.logger.info(f"Proxy received: {response.meta.get('proxy', 'No proxy')}")
        self.logger.info(f"User-Agent: {response.request.headers.get('User-Agent')}")
        self.logger.info(f"Received initial response, length: {len(response.text)}")
        
        # Check if we got a valid response
        if response.status != 200:
            self.logger.error(f"Received status code {response.status}. Response body: {response.text[:500]}...")
            return
        
        input_scripts = [
            ("ctl01", "Button 1 not found"),
            ("ctl02", "Button 2 not found"),
        ]

        for idx, (button_suffix, error_msg) in enumerate(input_scripts):
            script = f"""
            function main(splash, args)
                splash:init_cookies(args.cookies)
                splash:set_user_agent(args.ua)
                
                -- Set up headers to appear more like a real browser
                splash:set_custom_headers({{
                    ["Accept"] = "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
                    ["Accept-Language"] = "en-US,en;q=0.5",
                    ["Accept-Encoding"] = "gzip, deflate, br",
                    ["Connection"] = "keep-alive",
                    ["Upgrade-Insecure-Requests"] = "1",
                    ["Sec-Fetch-Dest"] = "document",
                    ["Sec-Fetch-Mode"] = "navigate",
                    ["Sec-Fetch-Site"] = "none",
                    ["Sec-Fetch-User"] = "?1",
                    ["Cache-Control"] = "max-age=0"
                }})
                
                -- Enable private mode to avoid caching
                splash.private_mode_enabled = true
                
                -- Add some randomization to appear more human-like
                local wait_time = math.random(2, 5)
                
                assert(splash:go(args.url))
                splash:wait(wait_time)
                
                splash:runjs("__doPostBack('ctl00$C$RptProdGroups$ctl05$LnkActiveAnnType','')")
                splash:wait(wait_time)
                
                local button = splash:select('input[name="ctl00$C$RptProdGroups$ctl08$RptProdGroupsSub${button_suffix}$ctl00"]')
                if button then
                    button:click()
                    splash:wait(wait_time)
                else
                    return "{error_msg}"
                end
                
                return {{html=splash:html(), cookies=splash:get_cookies()}}
            end
            """
            self.logger.info(f"Sending Splash request for input_idx: {idx}")
            yield SplashRequest(
                url=response.url,
                callback=self.parse_input,
                endpoint='execute',
                args={
                    'lua_source': script, 
                    'wait': 5, 
                    'cookies': response.data.get('cookies', []), 
                    'ua': self.settings.get('USER_AGENT'),
                    'timeout': 90,
                    'resource_timeout': 20
                },
                meta={'input_idx': idx},
                dont_filter=True,
            )

    def parse_input(self, response):
        input_idx = response.meta['input_idx']
        self.logger.info(f"Parsing input page for input_idx: {input_idx}")
        for data in self.extract_page_data(response):
            self.batch_data.append(data)
            if len(self.batch_data) >= self.batch_size:
                self.save_to_csv(self.batch_data)
                self.batch_data = [] 

        for page in range(2, self.max_pages + 1):
            self.logger.info(f"Navigating to page {page} for input_idx: {input_idx}")
            yield from self.navigate_to_page(response.url, page, input_idx, response.data.get('cookies', []))

    def navigate_to_page(self, url, page, input_idx, cookies):
        pagination_script = f"""
        function main(splash, args)
            splash:init_cookies(args.cookies)
            splash:set_user_agent(args.ua)
            
            -- Set up headers to appear more like a real browser
            splash:set_custom_headers({{
                ["Accept"] = "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
                ["Accept-Language"] = "en-US,en;q=0.5",
                ["Accept-Encoding"] = "gzip, deflate, br",
                ["Connection"] = "keep-alive",
                ["Upgrade-Insecure-Requests"] = "1",
                ["Sec-Fetch-Dest"] = "document",
                ["Sec-Fetch-Mode"] = "navigate",
                ["Sec-Fetch-Site"] = "none",
                ["Sec-Fetch-User"] = "?1",
                ["Cache-Control"] = "max-age=0"
            }})
            
            -- Enable private mode to avoid caching
            splash.private_mode_enabled = true
            
            -- Add some randomization to appear more human-like
            local wait_time = math.random(2, 5)
            
            assert(splash:go(args.url))
            splash:wait(wait_time)
            
            splash:runjs("__doPostBack('ctl00$C$RptProdGroups$ctl05$LnkActiveAnnType','')")
            splash:wait(wait_time)
            
            local button = splash:select('input[name="ctl00$C$RptProdGroups$ctl08$RptProdGroupsSub$ctl0{input_idx + 1}$ctl00"]')
            if button then
                button:click()
                splash:wait(wait_time)
            end
            
            splash:runjs("window.scrollTo(0, document.body.scrollHeight);")
            splash:wait(1)
            
            splash:runjs("__doPostBack('ctl00$C$CtlList','Page${page}');")
            splash:wait(wait_time)
            
            return {{html=splash:html(), cookies=splash:get_cookies()}}
        end
        """

        self.logger.info(f"Sending Splash request for page {page}, input_idx: {input_idx}")
        yield SplashRequest(
            url=url,
            callback=self.parse_page,
            endpoint='execute',
            args={
                'lua_source': pagination_script, 
                'wait': 5, 
                'cookies': cookies, 
                'ua': self.settings.get('USER_AGENT'),
                'timeout': 90,
                'resource_timeout': 20
            },
            meta={'input_idx': input_idx, 'page': page},
            dont_filter=True,
        )

    def parse_page(self, response):
        page = response.meta['page']
        self.logger.info(f"Parsing page: {page}")
        for data in self.extract_page_data(response):
            self.batch_data.append(data)
            if len(self.batch_data) >= self.batch_size:
                self.save_to_csv(self.batch_data)
                self.batch_data = [] 

    def closed(self, reason):
        """Lưu batch cuối cùng khi spider kết thúc"""
        if self.batch_data:
            self.save_to_csv(self.batch_data)
            self.logger.info("Saved final batch on spider close")
        self.logger.info(f"Spider closed: {reason}")

    def extract_page_data(self, response):
        orgs = response.css('table#ctl00_C_CtlList tr')
        if not orgs:
            self.logger.info("No table found in this page")
            return

        for org in orgs:
            try:
                tds = org.css('td')
                if len(tds) < 4:
                    self.logger.info("Skipping: Insufficient table columns")
                    continue

                time_str = tds[0].css('::text').get(default='').strip()[:10]
                if not time_str:
                    self.logger.info("Skipping: No time found")
                    continue
                time = datetime.strptime(time_str, '%d/%m/%Y')
                if time.date() != self.yesterday:
                    self.logger.info(f"Skipping: Date mismatch - {time.date()} vs {self.yesterday}")
                    continue

                orgname = org.css('p.enterprise_name::text').get(default='').strip()
                if not orgname:
                    self.logger.info("Skipping: No org name found")
                    continue

                orgtax = org.css('div.enterprise_code span::text').get(default='').strip().replace('MÃ SỐ DN:', '').strip()
                if len(orgtax) < 10:
                    self.logger.info(f"Skipping: Invalid tax code length - {orgtax}")
                    continue

                address = tds[2].css('::text').get(default='').strip()
                status = tds[3].css('div::text').get(default='').strip()

                self.logger.info(f"Extracted - Org name: {orgname}, Tax code: {orgtax}, Address: {address}, Status: {status}, Time: {time}")

                yield {
                    'org_name': orgname,
                    'tax_code': orgtax.strip(),
                    'time_created': time.strftime('%Y-%m-%d'),  
                    'address': address,
                    'status': status,
                    'month': self.yesterday.strftime('%Y%m'),
                }

            except Exception as e:
                self.logger.error(f"Error extracting data from organization: {e}")

    def save_to_csv(self, batch_data):
        try:
            if not batch_data:
                self.logger.info("No data in batch to save.")
                return

            new_df = pd.DataFrame(batch_data)
            csv_path = os.path.join(self.csv_path, f'dissolution_{self.yesterday}.csv')

            if os.path.exists(csv_path):
                existing_df = pd.read_csv(csv_path)
                combined_df = pd.concat([existing_df, new_df], ignore_index=True)
                combined_df.drop_duplicates(subset=['tax_code'], keep='last', inplace=True)
            else:
                combined_df = new_df

            combined_df.to_csv(csv_path, index=False)
            self.logger.info(f"Saved batch of {len(batch_data)} records to {csv_path}")

        except Exception as e:
            self.logger.warning(f"Error saving batch to CSV: {e}")