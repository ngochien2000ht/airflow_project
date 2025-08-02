from bs4 import BeautifulSoup
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager
from selenium.webdriver.common.by import By
from openpyxl import load_workbook
import pandas as pd
from time import sleep
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC

def append_df_to_excel(df, excel_path):
    try:
        df_excel = pd.read_excel(excel_path, dtype=str, engine='openpyxl')
    except FileNotFoundError:
        df_excel = pd.DataFrame(columns=df.columns)
    result = pd.concat([df_excel, df], ignore_index=True).drop_duplicates()
    result.to_excel(excel_path, index=False, engine='openpyxl')

def get_url(driver):
    soup = BeautifulSoup(driver.page_source, "html.parser")
    orgs = soup.find('table', {"id": "ctl00_C_CtlList"}).find_all('tr')
    orgs_name, orgs_tax, time_dk, address, status = [], [], [], [], []
    for org in orgs:
        name_tag = org.find('p', {"class": "enterprise_name"})
        if name_tag:
            time_ = org.find('td', {"align": "center"}).get_text(strip=True)
            orgname = name_tag.get_text(strip=True)
            orgtax = org.find('div', {"class": "enterprise_code"}).get_text(strip=True).replace('MÃ SỐ DN:', '')
            diachi = org.find_all('td')[2].get_text(strip=True)
            tinh_trang = org.find_all('td')[3].get_text(strip=True)
            tax_code = orgtax.strip()
            if tax_code not in orgs_tax and (len(tax_code) == 10 or len(tax_code) == 14) and tax_code:
                orgs_name.append(orgname)
                orgs_tax.append(tax_code)
                time_dk.append(time_[:10])
                address.append(diachi)
                status.append(tinh_trang)
    return orgs_name, orgs_tax, time_dk, address, status

def get_page(driver):
    orgs_name, orgs_tax, time_dk, address, status = [], [], [], [], []
    try:
        for i in range(2657):
            orgname, orgtax, timesign, addr, ttr = get_url(driver)
            driver.execute_script('window.scrollTo(0, document.body.scrollHeight);')
            if (i + 1) % 5 == 0:
                try:
                    next_button = driver.find_element(By.XPATH, '//*[@id="ctl00_C_CtlList"]/tbody/tr[22]/td/table/tbody/tr/td[8]/a')
                except:
                    next_button = driver.find_element(By.XPATH, '//*[@id="ctl00_C_CtlList"]/tbody/tr[22]/td/table/tbody/tr/td[6]/a')
            else:
                try:
                    next_button = WebDriverWait(driver, 10).until(
                        EC.presence_of_element_located((By.LINK_TEXT, str(i + 2)))
                    )
                    driver.execute_script("arguments[0].click();", next_button)
                except Exception as e:
                    print(f"Không tìm thấy nút chuyển trang: {e}")
                    break
            sleep(5)
            orgs_name += orgname
            orgs_tax += orgtax
            time_dk += timesign
            address += addr
            status += ttr
    except Exception as e:
        print(f"Error in get_page: {e}")
        return orgs_name, orgs_tax, time_dk, address, status
    return orgs_name, orgs_tax, time_dk, address, status

def job():
    options = webdriver.ChromeOptions()
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_experimental_option('prefs', {"profile.managed_default_content_settings.images": 2})
    options.add_experimental_option('prefs', {'disk-cache-size': 4096})

    driver = webdriver.Chrome(options=options, service=Service(ChromeDriverManager().install()))
    print("ChromeDriver version:", driver.capabilities.get('chrome', {}).get('chromedriverVersion', 'Unknown'))

    driver.get('https://bocaodientu.dkkd.gov.vn/egazette/Forms/Egazette/DefaultAnnouncements.aspx')
    sleep(2)
    try:
        driver.find_element(By.XPATH, '/html/body/form/div[3]/div[2]/div[2]/div/div[2]/div[1]/div[2]/div[2]/div[1]/div[1]/a').click()
    except:
        try:
            driver.get('https://bocaodientu.dkkd.gov.vn/egazette/default.aspx')
            sleep(2)
            driver.find_element(By.XPATH, '/html/body/form/div[3]/div[2]/div[2]/div/div[2]/div[1]/div[2]/div[2]/div[1]/div[1]/a').click()
        except:
            print("Error: Unable to find the element to click.")
            driver.quit()
            return
    sleep(2)

    driver.find_element(By.XPATH, '/html/body/form/div[3]/div[2]/div[2]/div/div[2]/div[1]/div[2]/div[2]/div[1]/div[5]/a').click()
    sleep(2)
    driver.find_element(By.XPATH, '/html/body/form/div[3]/div[2]/div[2]/div/div[2]/div[1]/div[2]/div[2]/div[1]/div[8]/input[1]').click()
    sleep(2)
    orgs_name, orgs_tax, time_dk, address, status = get_page(driver)
    df = pd.DataFrame({'org_name': orgs_name, 'tax_code': orgs_tax, 'time_created': time_dk, 'address': address, 'status': status})
    append_df_to_excel(df, "dissolution.xlsx")

    driver.find_element(By.XPATH, '/html/body/form/div[3]/div[2]/div[2]/div/div[2]/div[1]/div[2]/div[2]/div[1]/div[8]/input[2]').click()
    sleep(2)
    orgs_name, orgs_tax, time_dk, address, status = get_page(driver)
    df = pd.DataFrame({'org_name': orgs_name, 'tax_code': orgs_tax, 'time_created': time_dk, 'address': address, 'status': status})
    append_df_to_excel(df, "dissolution.xlsx")
    print("\nEnd dissolution...\n")

    driver.close()

if __name__ == "__main__":
    job()
