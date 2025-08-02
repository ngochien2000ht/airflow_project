import scrapy
from ...items import TaxcodeItems
from datetime import datetime

class OrgDailySpider(scrapy.Spider):
    name = "crawl_for_industry"
    allowed_domains = ["hsctvn.com"]
    custom_settings = {
        'RETRY_ENABLED' : True,
        'RETRY_TIMES' : 3,
        'RETRY_HTTP_CODES' : [500, 502, 503, 504, 522, 524, 408, 429],
        'LOG_LEVEL' : 'INFO',
        'LOG_LEVEL' : 'DEBUG',
        

        # Proxy setting
        'ROTATING_PROXY_LIST_PATH': '../proxies.txt',
        'DOWNLOADER_MIDDLEWARES': {
            'scrapy.downloadermiddlewares.httpcompression.HttpCompressionMiddleware': 810,
            'scrapy.downloadermiddlewares.redirect.RedirectMiddleware': 600,
            'company_scraper.middlewares.RandomUserAgentMiddleware': 400,
            'rotating_proxies.middlewares.RotatingProxyMiddleware': 350,
            'rotating_proxies.middlewares.BanDetectionMiddleware': 360,
            'company_scraper.middlewares.WebshareProxyMiddleware' :120,

        },
        'ROTATING_PROXY_BACKOFF_BASE' : 300,
        'ROTATING_PROXY_CLOSE_SPIDER' : False,
        'DOWNLOAD_TIMEOUT' : 30,
        'ITEM_PIPELINES' : {
           "company_scraper.pipelines.CompanyScraperPipeline": 900,
        }
    }

    # def start_requests(self):
    #     list_industries = ['85:3216']               ##,'85100:21204','85200:19463','853:128','8531:52000','85311:5445','85312:4658','8532:77000','85321:6063','85322:6921'#

    #     start_urls = []
    #     for industry in list_industries:
    #         code, count = industry.split(':')
    #         url = f'https://hsctvn.com/industry-{code}/a/{count}/page-1'
    #         start_urls.append(url)

    #     for url in start_urls:
    #         request =  scrapy.Request(
    #             url, 
    #             callback=self.parse, 
    #             errback=self.errback_httpbin,
    #             meta={
    #                 'dont_verify': True,
    #                   },  
    #             )

    #         yield request

    def start_requests(self):
        keywords = ['truong cao dang']              
        #'truong tieu hoc' truong cao dang
        for keyword in keywords:
            encoded_keyword = keyword.replace(' ', '%20')
            url = f'https://hsctvn.com/search?key={encoded_keyword}&page=1'

            request =  scrapy.Request(
                url, 
                callback=self.parse, 
                errback=self.errback_httpbin,
                meta={
                    'dont_verify': True,
                    'keyword': keyword
                      },  
                )

            yield request

    def parse(self, response):
        self.logger.info(f'Processing {response.url}')
        self.logger.info(f'User-Agent: {response.request.headers.get("User-Agent")}')
        proxy = response.meta.get('proxy', 'No proxy')
        self.logger.info(f'Use Proxy: {proxy}')
        companies = response.xpath('//div[@class="box_content"]/ul[@class="hsdn"]/li')

        if not companies:
            self.logger.warning(f"No companies found on {response.url}")

        for company in companies:
            tax_code = company.xpath('h3/a/@title').get()
            hsct_url = company.xpath('h3/a/@href').get()

            if tax_code and hsct_url:
                tax_code = tax_code.split(' - ')[0]
                hsct_url = 'https://hsctvn.com/'+ hsct_url
                yield scrapy.Request(
                    url=hsct_url,
                    callback=self.parse_detail,
                    errback=self.errback_httpbin,
                )

        next_page = self.get_next_page(response)
        if next_page:
            yield response.follow(next_page, self.parse)
        else:
            self.logger.info("This is the last page")
            
        
    def parse_detail(self, response):
        self.logger.info(f'Crawling detail for {response.url}')
        item = TaxcodeItems()

        item['web_scraper_start_url'] = response.url
        name = response.xpath('//ul[@class="hsct"]/li/h1/text()').get()
        if name:
            item['name'] = name
        international_name = response.xpath('//ul[@class="hsct"]/li[contains(text(), "Tên quốc tế:")]/text()').get()
        if international_name:
            international_name = international_name.strip().replace('☷ Tên quốc tế: ', '')
            item['trading_name'] = international_name

        tax_code = response.xpath('//ul[@class="hsct"]/li[i[@class="fa fa-hashtag"]]/text()').get().strip().replace('Mã số thuế: ', '')
        if tax_code:
            item['tax_code'] = tax_code
        address = response.xpath('//ul[@class="hsct"]/li[i[@class="fa fa-map-marker"]]/text()').get().strip().replace('Địa chỉ thuế: ', '')
        if address:
            item['address'] = address
        own_direct = response.xpath('//ul[@class="hsct"]/li[i[@class="fa fa-user-o"]]/a/text()').get()
        if own_direct:
            own_direct = own_direct.strip()
            item['own_direct'] = own_direct
        phone = response.xpath('//ul[@class="hsct"]/li[i[@class="fa fa fa-phone"]]/text()').get()
        if phone:
            phone = phone.strip().replace('Điện thoại: ', '')
            item['phone'] = phone
        encoded_string = response.xpath('//ul[@class="hsct"]/li[i[@class="fa fa-envelope-o"]]').get()
        if encoded_string:
            encoded_email = encoded_string.split('data-cfemail="')[1].split('"')[0]
            decoded = bytes.fromhex(encoded_email)
            email = ''
            key = decoded[0]
            for i in range(1, len(decoded)):
                email += chr(decoded[i] ^ key)
            item['email'] = email
        active_day = response.xpath('//ul[@class="hsct"]/li[i[@class="fa fa-calendar"]]/a/text()').get()
        if active_day:
            active_day = active_day.strip()
            item['active_day'] = active_day
        status = response.xpath('//ul[@class="hsct"]/li[i[@class="fa fa-info"]]/text()').get()
        if status:
            status = status.strip().replace('Trạng thái: ', '')
            item['status'] = status
        
        # Industries
        industries = response.xpath('//ul[@class="hsdn nnkd"]//div')
        if industries:
            main_industries = []
            main_vsic_name = []
            secondary_industries = []
            for industry in industries:
                industry_code = industry.xpath('./span/text()').get()
                industry_name = industry.xpath('./a/text()').get()
                if industry_code and industry_name:
                    if 'active' in industry.xpath('@class').get(''):
                        main_industries.append(industry_code.strip())
                        main_vsic_name.append(industry_name.strip())
                    else:
                        secondary_industries.append(industry_code.strip())

            item['industry']=secondary_industries
            item['main_vsic_code']=main_industries
        yield item

    def get_next_page(self, response):
        # Find the active page link
        active_link = response.xpath('//div[@class="next-page"]//a[@class="active"]')
        if not active_link:
            return None
        # Get the next sibling link
        next_link = active_link.xpath('following-sibling::a[1]')
        if not next_link:
            return None

        return next_link.xpath('@href').get()

    def log(self, message):
        self.logger.info(f"{datetime.now()}: {message}")

    def closed(self, reason):
        self.logger.info(f"Spider closed: {reason}")  

    def errback_httpbin(self, failure):
        self.logger.error(f"Error on {failure.request.url}: {str(failure)}")
