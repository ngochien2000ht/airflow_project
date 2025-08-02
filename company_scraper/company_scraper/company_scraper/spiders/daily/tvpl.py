import scrapy
from ...items import TaxcodeItems
from datetime import datetime

START_DATE = '01/07/2025'
FINISH_DATE = '15/07/2025'

class OrgDailySpider(scrapy.Spider):
    name = "tvpl"
    allowed_domains = ["thuvienphapluat.vn"]
    custom_settings = {
        'RETRY_ENABLED' : True,
        'RETRY_TIMES' : 3,
        'RETRY_HTTP_CODES' : [500, 502, 503, 504, 522, 524, 408, 429],

        # Proxy setting
        'ROTATING_PROXY_LIST_PATH': '../proxies.txt',
        'DOWNLOADER_MIDDLEWARES': {
            'scrapy.downloadermiddlewares.httpcompression.HttpCompressionMiddleware': 810,
            'scrapy.downloadermiddlewares.redirect.RedirectMiddleware': 600,
            'company_scraper.middlewares.middlewares.RandomUserAgentMiddleware': 400,
            'rotating_proxies.middlewares.RotatingProxyMiddleware': 350,
            'rotating_proxies.middlewares.BanDetectionMiddleware': 360,
        },
        'ROTATING_PROXY_BACKOFF_BASE' : 300,
        'ROTATING_PROXY_CLOSE_SPIDER' : False,
        'DOWNLOAD_TIMEOUT' : 30,
        'ITEM_PIPELINES' : {
           "company_scraper.pipelines.CompanyScraperPipeline": 900,
        }
    }

    def start_requests(self):
        start_urls = [f'https://thuvienphapluat.vn/ma-so-thue/tra-cuu-ma-so-thue-doanh-nghiep?timtheo=ma-so-thue&tukhoa=&ngaycaptu={START_DATE}&ngaycapden={FINISH_DATE}&ngaydongmsttu=&ngaydongmstden=&vondieuletu=&vondieuleden=&loaihinh=0&nganhnghe=0&tinhthanhpho=0&quanhuyen=0&phuongxa=0&page=1&pageSize=50'] 
        for url in start_urls:
            request =  scrapy.Request(
                url, 
                callback=self.parse, 
                errback=self.errback_httpbin,
                meta={
                    'dont_verify': True,
                      },  
                )

            yield request

    def parse(self, response):
        self.logger.info(f'Processing {response.url}')
        self.logger.info(f'User-Agent: {response.request.headers.get("User-Agent")}')
        proxy = response.meta.get('proxy', 'No proxy')
        self.logger.info(f'Use Proxy: {proxy}')
        companies = response.xpath('//div[@id="dvResultSearch"]//table//tr[@class]')

        if not companies:
            self.logger.warning(f"No companies found on {response.url}")

        for company in companies:
            tax_code = company.xpath('td[2]/a/strong/text()').get()
            hsct_url = company.xpath('td[2]/a/@href').get()
            print(tax_code)
            if tax_code and hsct_url:
                tax_code = tax_code.split(' - ')[0]
                hsct_url = 'https://thuvienphapluat.vn'+ hsct_url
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
        name = response.xpath('//ul[@id="ThongTinDoanhNghiep"]//span[@id="fill_TenDoanhNghiep"]/text()').get()
        if name:
            item['name'] = name

        international_name = response.xpath('//ul[@id="ThongTinDoanhNghiep"]//span[@id="fill_TenQuocTe"]/text()').get()
        if international_name:
            item['trading_name'] = international_name

        tax_code = response.xpath('//ul[@id="ThongTinDoanhNghiep"]//span[@id="fill_MaSoThue"]/text()').get()
        if tax_code:
            item['tax_code'] = tax_code

        address = response.xpath('//ul[@id="ThongTinDoanhNghiep"]//span[@id="fill_DiaChiTruSo"]/text()').get()
        if address:
            item['address'] = address

        own_direct = response.xpath('//ul[@id="ThongTinDoanhNghiep"]//ul[@class="no-pd-left"]/li/div[1]/text()').get()
        if own_direct:
            own_direct = own_direct.strip()
            item['own_direct'] = own_direct

        active_day = response.xpath('//span[contains(text(), "Ngày cấp")]/ancestor::li//div[@class="col-md-9"]/span/text()').get()
        if active_day:
            print(active_day.strip())
        status = response.xpath('//span[contains(text(), "Tình trạng:")]/ancestor::li//div[@class="col-md-9"]/span/text()').get()
        if status:
            item['status'] = status
        
        # Industries
        main_industry = response.xpath('//i[contains(text(), "(Ngành nghề chính)")]/ancestor::li//div[@class="col-md-9"]/b/text()').get()
        main_vsic_name = response.xpath('//i[contains(text(), "(Ngành nghề chính)")]/ancestor::li//div[@class="col-md-3"]/b/text()').get()
        item['main_industry'] = main_industry.strip() if main_industry else None
        item['main_vsic_name'] = main_vsic_name.strip() if main_vsic_name else None

        main_industry_element = response.xpath('//li[@class="list-group-item" or @class="list-group-item "][.//text()[contains(., "(Ngành nghề chính)")]]')
        next_list_items = main_industry_element.xpath('following-sibling::li[@class="list-group-item" or @class="list-group-item " or @class="list-group-item hidden-item"]')
        if next_list_items:
            secondary_industries = []
            for item in next_list_items:
                industry_code = item.xpath('div/div[@class="col-md-3"]/text()').get()
                secondary_industries.append(industry_code)
            secondary_industries_ = [x.strip() for x in secondary_industries if isinstance(x,str) and x.strip()]
            item['secondary_industries'] = secondary_industries_ if secondary_industries_ else None

    def get_next_page(self, response):
        # Find the active page link
        active_link = response.xpath('//ul[@class="pagination"]//li[contains(@class, "active")]')
        if not active_link:
            return None
        # Get the next sibling link
        next_link = active_link.xpath('following-sibling::li[1]/a/@href').get()

        return next_link

    def log(self, message):
        self.logger.info(f"{datetime.now()}: {message}")

    def closed(self, reason):
        self.logger.info(f"Spider closed: {reason}")  

    def errback_httpbin(self, failure):
        self.logger.error(f"Error on {failure.request.url}: {str(failure)}")
