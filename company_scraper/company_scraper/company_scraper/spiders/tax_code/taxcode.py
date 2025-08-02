import scrapy
from ...items import TaxcodeItems
from datetime import datetime

class TaxcodeSpider(scrapy.Spider):
    name = "taxcode"
    allowed_domains = ["hsctvn.com"]
    start_url = "https://hsctvn.com/search"
    custom_settings = {
        'USER_AGENT': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
        # 'LOG_LEVEL' : 'INFO',
        'DOWNLOADER_MIDDLEWARES' : {
            'scrapy_splash.SplashCookiesMiddleware': 723,
            'scrapy_splash.SplashMiddleware': 725,
            'scrapy.downloadermiddlewares.httpcompression.HttpCompressionMiddleware': 810,
            'scrapy.downloadermiddlewares.useragent.UserAgentMiddleware': None,
            'company_scraper.middlewares.middlewares.RandomUserAgentMiddleware': 400,
            'rotating_proxies.middlewares.RotatingProxyMiddleware': 350,
            'rotating_proxies.middlewares.BanDetectionMiddleware': 360,
            'company_scraper.middlewares.middlewares.WebshareProxyMiddleware' :120,
        },
        # ROTATING_PROXY
        'ROTATING_PROXY_LIST_PATH': '../proxies.txt',
        'ROTATING_PROXY_BACKOFF_BASE' : 300,
        'ROTATING_PROXY_CLOSE_SPIDER' : False,
    }

    def __init__(self, tax_codes=None, *args, **kwargs):
        super(TaxcodeSpider, self).__init__(*args, **kwargs)
        self.tax_codes = tax_codes.split(',') if tax_codes else []

    def start_requests(self):
        self.logger.info(f"Tax codes: {self.tax_codes}")
        taxcodes=self.tax_codes
        for taxcode in taxcodes:
            request =  scrapy.Request(
                url=f"https://hsctvn.com/search?key={taxcode}", 
                callback=self.parse_search_url, 
                errback=self.errback_httpbin,
                )
            yield request

    def parse_search_url(self, response):
        self.logger.info(f'Processing {response.url}')
        companies = response.xpath('//div[@class="box_content"]/ul[@class="hsdn"]/li')

        if not companies:
            self.logger.warning(f"No companies found on {response.url}")
            yield self.process_next_taxcode(response)
        else:
            tax_code = companies[0].xpath('h3/a/@title').get()
            hsct_url = companies[0].xpath('h3/a/@href').get()

            if tax_code and hsct_url:
                tax_code = tax_code.split(' - ')[0]
                hsct_url = 'https://hsctvn.com/'+ hsct_url
                yield scrapy.Request(
                    url=hsct_url,
                    callback=self.parse_detail,
                    errback=self.errback_httpbin,
                )
            else:
                yield self.process_next_taxcode(response)
            
        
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

    def log(self, message):
        self.logger.info(f"{datetime.now()}: {message}")

    def closed(self, reason):
        self.logger.info(f"Spider closed: {reason}")  

    def errback_httpbin(self, failure):
        self.logger.error(f"Error on {failure.request.url}: {str(failure)}")
