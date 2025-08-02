from itemadapter import ItemAdapter
import csv
from datetime import datetime, timedelta
import os
import re


class CompanyScraperPipeline:
    def __init__(self):
        self.file = None
        self.csv_writer = None
        self.yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
        self.processed_tax_codes = set()
        self.order_counter = 1
        self.month = (datetime.now() - timedelta(days=1)).strftime('%Y%m')

    def open_spider(self, spider):
        if spider.name in ['taxcode', 'org_daily', 'masothue','crawl_for_industry']:
            output_dir = 'output/processed'
            os.makedirs(output_dir, exist_ok=True)
            filename = f'{output_dir}/{spider.name}-{self.yesterday}.csv'
            self.file = open(filename, 'w', newline='', encoding='utf-8')
            self.csv_writer = csv.writer(self.file)
            self.csv_writer.writerow([
                'web-scraper-order' ,
                'web-scraper-start-url',
                'tax_code', 
                'industry',
                'name',
                'trading_name', 
                'active_day',
                'status', 
                'address', 
                'own_direct', 
                'phone', 
                'type_business', 
                'main_vsic_name', 
                'main_vsic_code' ,
                'email',
                'month'
                ])

    def close_spider(self, spider):
        if self.file:
            self.file.close()

        if spider.name == 'taxcode':
            output_dir = 'output/raw'
            for filename in os.listdir(output_dir):
                if filename.startswith('taxcode_'):
                    os.remove(os.path.join(output_dir, filename))

    def process_item(self, item, spider):
        if spider.name in ['taxcode', 'org_daily', 'masothue','crawl_for_industry']:
            adapter = ItemAdapter(item)
            tax_code = adapter.get('tax_code')
            
            if tax_code not in self.processed_tax_codes:
                self.processed_tax_codes.add(tax_code)
                
                web_scraper_order = f"{self.yesterday}-{self.order_counter:04d}"
                self.order_counter += 1

                industry = adapter.get('industry', [])
                industry_str = ';'.join(industry) if isinstance(industry, list) else industry

                main_vsic_code = adapter.get('main_vsic_code', [])
                if isinstance(main_vsic_code, list) and main_vsic_code:
                    main_vsic_code_str = main_vsic_code[0]
                else:
                    main_vsic_code_str = None

                normalized_phone = self.normalize_phone(adapter.get('phone', ''))
                normalized_email = self.normalize_email(adapter.get('email', ''))
                normalized_owner_direct = self.normalize_owner_direct(adapter.get('own_direct', ''))
                normalized_address = self.normalize_address(adapter.get('address', ''))
                normalized_business_type = self.determine_business_type(adapter.get('name', ''))

                row = [
                    web_scraper_order,
                    adapter.get('web_scraper_start_url', ''),
                    tax_code,
                    industry_str,
                    adapter.get('name', ''),
                    adapter.get('trading_name', ''),
                    adapter.get('active_day', ''),
                    adapter.get('status', ''),
                    normalized_address,
                    normalized_owner_direct,
                    normalized_phone,
                    normalized_business_type,
                    adapter.get('main_vsic_name', ''),
                    main_vsic_code_str,
                    normalized_email,
                    self.month
                ]
                
                self.csv_writer.writerow(row)
            return item
        
    def normalize_address(self, address):
        provinces = [
            "Hà Nội", "Hải Phòng", "Đà Nẵng", "Cần Thơ", "Hồ Chí Minh", "Thanh Hoá",
            "An Giang", "Bà Rịa - Vũng Tàu", "Bắc Giang", "Bắc Kạn", "Bạc Liêu", "Bắc Ninh",
            "Bến Tre", "Bình Định", "Bình Dương", "Bình Phước", "Bình Thuận", "Cà Mau",
            "Cao Bằng", "Đắk Lắk", "Đắk Nông", "Điện Biên", "Đồng Nai", "Đồng Tháp",
            "Gia Lai", "Hà Giang", "Hà Nam", "Hà Tĩnh", "Hải Dương", "Hậu Giang",
            "Hòa Bình", "Hưng Yên", "Khánh Hòa", "Kiên Giang", "Kon Tum", "Lai Châu",
            "Lâm Đồng", "Lạng Sơn", "Lào Cai", "Long An", "Nam Định", "Nghệ An",
            "Ninh Bình", "Ninh Thuận", "Phú Thọ", "Phú Yên", "Quảng Bình", "Quảng Nam",
            "Quảng Ngãi", "Quảng Ninh", "Quảng Trị", "Sóc Trăng", "Sơn La", "Tây Ninh",
            "Thái Bình", "Thái Nguyên", "Thanh Hóa", "Thừa Thiên Huế", "Tiền Giang",
            "Trà Vinh", "Tuyên Quang", "Vĩnh Long", "Vĩnh Phúc", "Yên Bái"
        ]

        address = address.strip()  
        address = re.sub(r'\b( ,)\b', "", address)
        address = re.sub(r'\b(, Việt Nam)', "", address)
        address = re.sub(r'\b(HCM)\b', 'Hồ Chí Minh', address, flags=re.IGNORECASE)
        address = re.sub(r'\b(Thành phố|TP|Tp)\b', 'Tp.', address, flags=re.IGNORECASE)

        street_pattern = r'^(.*?),\s*(Phường|Xã|Thị trấn|Thị Trấn|Thị xã|Thị Xã|Quận|Huyện|Tp\.)' 
        ward_pattern = r'(Phường|Xã|Thị trấn|Thị Trấn)\s[\w\s\-]+'  
        district_pattern = r'(Quận|Huyện|Thị xã|Thị Xã|Tp.)\s[\w\s\-]+' 
        province_regex = r"(?:Tp\.?|Thành phố)?\s?(" + "|".join(provinces) + r")$"

        street = re.search(street_pattern, address)
        ward = re.search(ward_pattern, address)
        district = re.search(district_pattern, address)
        province = re.search(province_regex, address)

        street = street.group(1) if street else None
        ward = ward.group(0) if ward else None
        district = district.group(0) if district else None
        province = province.group(1) if province else None 

        normalized_parts = []
        if street:
            normalized_parts.append(street.strip())
        if ward:
            normalized_parts.append(ward.strip())
        if district:
            normalized_parts.append(district.strip())
        if province:
            normalized_parts.append(province.strip())

        normalized_address = "; ".join(normalized_parts)

        return normalized_address

    def normalize_phone(self, phone):
        phone = re.sub(r'[\s\.\-/]', '', phone)
        phone = re.sub(r'^\+?84', '0', phone)

        if not re.match(r'^\d{10,11}$', phone):
            return None 
        return phone
    
    def normalize_email(self, email):
        email = email.strip()
        email = email.lower()
        email_regex = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        
        if not re.match(email_regex, email):
            return None 
        return email
    
    def normalize_date(self, active_day):
        try:
            date_obj = datetime.strptime(active_day, "%d/%m/%Y")
            date_obj = date_obj.date()
            return date_obj.strftime("%Y-%m-%d")
        except ValueError:
            return None
        
    def normalize_owner_direct(self, owner_direct):
        name = owner_direct.strip()
        name = re.sub(r'[^a-zA-ZÀ-Ỹà-ỹ\s]', '', name) 
        name = re.sub(r'\s+', ' ', name)
        name = name.title()

        return name
    
    def determine_business_type(self, name):
        name = name.lower()
        
        business_types = [
            ('công ty tnhh một thành viên', 'Công ty TNHH Một thành viên'),
            ('công ty tnhh hai thành viên trở lên', 'Công ty TNHH Hai thành viên trở lên'),
            ('công ty tnhh', 'Công ty TNHH'),
            ('công ty cổ phần', 'Công ty Cổ phần'),
            ('công ty cp', 'Công ty Cổ phần'),
            ('doanh nghiệp tư nhân', 'Doanh nghiệp tư nhân'),
            ('dntn', 'Doanh nghiệp tư nhân'),
            ('hộ kinh doanh', 'Hộ kinh doanh'),
            ('hkd', 'Hộ kinh doanh'),
            ('hợp tác xã', 'Hợp tác xã'),
            ('htx', 'Hợp tác xã'),
            ('liên hiệp hợp tác xã', 'Liên hiệp Hợp tác xã'),
            ('công ty hợp danh', 'Công ty hợp danh'),
            ('doanh nghiệp xã hội', 'Doanh nghiệp xã hội'),
            ('quỹ đầu tư', 'Quỹ đầu tư'),
            ('văn phòng đại diện', 'Văn phòng đại diện'),
            ('chi nhánh', 'Chi nhánh'),
            ('địa điểm kinh doanh', 'Địa điểm kinh doanh'),
            ('đơn vị trực thuộc', 'Đơn vị trực thuộc'),
            ('câu lạc bộ', 'Câu lạc bộ'),
            ('clb', 'Câu lạc bộ'),
            ('viện', 'Viện nghiên cứu/Viện khoa học'),
            ('viện hàn lâm', 'Viện Hàn lâm'),
            ('khu công nghiệp', 'Khu công nghiệp'),
            ('kcn', 'Khu công nghiệp'),
            ('đại lý', 'Đại lý'),
            ('nhà sách', 'Nhà sách'),
            ('công ty', 'Công ty') 
        ]
        
        for keyword, business_type in business_types:
            if keyword in name:
                return business_type
        
        if any(word in name for word in ['hiệp hội', 'hội', 'liên hiệp']):
            return 'Hiệp hội/Hội'
        elif any(word in name for word in ['trường', 'đại học', 'học viện']):
            return 'Cơ sở giáo dục'
        elif any(word in name for word in ['bệnh viện', 'phòng khám', 'trung tâm y tế']):
            return 'Cơ sở y tế'
        elif any(word in name for word in ['nhà máy', 'xí nghiệp', 'cơ sở sản xuất']):
            return 'Cơ sở sản xuất'
        elif any(word in name for word in ['viện nghiên cứu', 'trung tâm nghiên cứu']):
            return 'Viện nghiên cứu'
        elif any(word in name for word in ['trung tâm thương mại', 'siêu thị']):
            return 'Trung tâm thương mại'
        elif any(word in name for word in ['nhà hàng', 'quán ăn', 'quán café']):
            return 'Dịch vụ ăn uống'
        elif any(word in name for word in ['khách sạn', 'nhà nghỉ', 'resort']):
            return 'Dịch vụ lưu trú'
        
        return ''
