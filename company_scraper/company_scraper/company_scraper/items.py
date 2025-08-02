# Define here the models for your scraped items
#
# See documentation in:

from scrapy import Item, Field

class TaxcodeItems(Item):

    web_scraper_start_url=Field()
    tax_code = Field()
    industry = Field()
    name = Field()
    trading_name = Field()
    active_day = Field()
    status = Field()
    address = Field()
    own_direct = Field()
    phone = Field()
    type_business = Field() 
    main_vsic_name = Field() 
    main_vsic_code = Field()
    email = Field()

class DissolutionItems(Item):
    org_name = Field()
    tax_code = Field()
    time_created = Field()
    address = Field()
    status = Field()
    month = Field()