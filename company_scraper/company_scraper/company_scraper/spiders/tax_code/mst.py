import scrapy
from scrapy_splash import SplashRequest
from ...items import TaxcodeItems
 
class MasothueSpider(scrapy.Spider):
    name = 'masothue'
    custom_settings = {
        # Splash settings
        'SPLASH_URL' : 'http://172.16.15.2:8050',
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
        'SPIDER_MIDDLEWARES' : {
            'scrapy_splash.SplashDeduplicateArgsMiddleware': 100,
        },
        'DUPEFILTER_CLASS' : 'scrapy_splash.SplashAwareDupeFilter',
        #PIPELINES
        'ITEM_PIPELINES': {
           "company_scraper.pipelines.CompanyScraperPipeline": 900,
        }, 
        # Enable cookies
        'COOKIES_ENABLED' : True,

        # Add delay and retries
        'DOWNLOAD_DELAY' : 3,
        'RETRY_ENABLED' : True,
        'RETRY_TIMES' : 3,
        'RETRY_HTTP_CODES' : [502, 503, 504, 429],
        
        # Handle HTTP status codes
        'HTTPERROR_ALLOWED_CODES' : [403, 502],
        
        # Enable redirects
        'REDIRECT_ENABLED' : True,

        # ROTATING_PROXY
        'ROTATING_PROXY_LIST_PATH': '../proxies.txt',
        'ROTATING_PROXY_BACKOFF_BASE' : 300,
        'ROTATING_PROXY_CLOSE_SPIDER' : False,
    }

    def __init__(self, tax_codes=None, *args, **kwargs):
        super(MasothueSpider, self).__init__(*args, **kwargs)
        self.tax_codes = tax_codes.split(',') if tax_codes else []
 
    def start_requests(self):
        # tax_codes = ['0110232349','0318959486']
        tax_codes = self.tax_codes
        for tax_code in tax_codes:
            url = f"https://masothue.com/{tax_code}-mst"
            yield SplashRequest(
                url=url,
                callback=self.parse,
                args={'wait': 3.0},  # Wait 3 seconds for JavaScript rendering
                meta={'original_url': url},
                endpoint='render.html',
                errback=self.handle_error,
            )
 
    def parse(self, response):
        self.logger.info(f"Response status: {response.status} for URL: {response.url}")
        self.logger.info(f'User-Agent: {response.request.headers.get("User-Agent")}')
        proxy = response.meta.get('proxy', 'No proxy')
        self.logger.info(f'Use Proxy: {proxy}')
        item = TaxcodeItems()

        item['web_scraper_start_url'] = response.url
        company_name = response.xpath('//table[@class="table-taxinfo"]//th[@itemprop="name"]/span/text()').get()
        if company_name:
            company_name = company_name.strip()
            item['name'] = company_name
            
        international_name = response.xpath('//table[@class="table-taxinfo"]//td[@itemprop="alternateName"]/span/text()').get()
        if international_name:
            international_name = international_name.strip()
            item['trading_name'] = international_name

        tax_code = response.xpath('//table[@class="table-taxinfo"]//td[@itemprop="taxID"]/span/text()').get()
        item['tax_code'] = tax_code

        address = response.xpath('//table[@class="table-taxinfo"]//td[@itemprop="address"]/span/text()').get()
        if address:
            item['address'] = address
        own_direct = response.xpath('//table[@class="table-taxinfo"]//tr[@itemprop="alumni"]/td[2]/span/a/text()').get() #/span/text()
        if own_direct:
            own_direct = own_direct.strip()
            item['own_direct'] = own_direct
        phone = response.xpath('//table[@class="table-taxinfo"]//td[@itemprop="telephone"]/em/text()').get()
        if phone:
            phone = phone.strip()
            item['phone'] = phone
        active_day = response.xpath('//td[.//i[contains(@class, "fa-calendar")]]/following-sibling::td/span[@class="copy"]/text()').get()
        if active_day:
            active_day = active_day.strip()
            item['active_day'] = active_day
        status = response.xpath('//td[.//i[@class="fa fa-info"]]/following-sibling::td/a/text()').get()
        if status:
            status = status.strip()
            item['status'] = status
        
        # Industries 
        industries = response.xpath('//div[@class ="container"]//table[@class="table"]/tbody/tr')
        if industries:
            main_industries = []
            main_vsic_name = []
            secondary_industries = []
            for industry in industries:
                industry_code = industry.xpath('./td[1]/a/text()').get()
                if industry_code:
                    secondary_industries.append(industry_code)

                main_code = industry.xpath('./td[1]/strong/a/text()').get()
                main_name = industry.xpath('./td[2]/strong/a/text()').get()
                if main_code:
                    main_industries.append(main_code)
                    main_vsic_name.append(main_name)

            item['industry']=secondary_industries
            item['main_vsic_code']=main_industries
        yield item
 
 
    def handle_error(self, failure):
        # Log error details
        self.logger.error(f"Request failed: {failure}")
        if failure.check(scrapy.spidermiddlewares.httperror.HttpError):
            response = failure.value.response
            self.logger.error(f"HTTP Error {response.status}: {response.text[:1000]}")