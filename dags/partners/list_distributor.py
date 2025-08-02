from datetime import datetime,timedelta
from airflow import DAG
from airflow.models.connection import Connection
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
import yaml
import psycopg2
import numpy as np
import psycopg2.extras as extras
from sqlalchemy import create_engine

real_time = datetime.now()

default_args = {
    'owner': 'hotsea',
    'retries': 1,
    'retry_delay': timedelta(minutes = 5),
    'database': 'standardized',
    'dk': real_time.strftime("%Y-%m-%d"),
    'today': real_time.strftime("%Y%m%d"),
    'action' : 'insert'  # thay đổi action theo yêu cầu
}

postgres_db_host = None
postgres_db_user = None
postgres_db_password = None

with open(r'config.yml') as config_file:
    configuration = yaml.full_load(config_file)
    if configuration.get('postgres') is None:
        raise ValueError('[ERROR] Missing \'postgres\' section in configuration file')

    postgres_db_host = configuration.get('postgres').get('host')
    if postgres_db_host is None:
        raise ValueError('[ERROR] Missing \'host\' option in \'postgres\' section in configuration file')

    postgres_db_user = configuration.get('postgres').get('user')
    if postgres_db_user is None:
        raise ValueError('[ERROR] Missing \'user\' option in \'postgres\' section in configuration file')

    postgres_db_password = configuration.get('postgres').get('password')
    if postgres_db_password is None:
        raise ValueError('[ERROR] Missing \'password\' option in \'postgres\' section in configuration file')


c = Connection(
  conn_id="postgresql_local",
  conn_type="postgresql",
  description="local db",
  host=postgres_db_host,
  login=postgres_db_user,
  password=postgres_db_password
)

def list_distributor (connection, database):
    hook = PostgresHook({}, connection = connection)
    hook.database = database
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    df = pd.read_excel('/mnt/d/ATALINK_works/Sales_Setting/list_distributor.xlsx',sheet_name='Dis_list',dtype=str,na_filter=False)
    df = df.applymap(lambda x: str(x).strip().replace('\n', ''))
    engine = create_engine(f'postgresql://{postgres_db_user}:{postgres_db_password}@{postgres_db_host}:5432/{database}')
    df.to_sql("list_distribitor",engine,schema='raw', if_exists='replace', index=False)
    cursor.execute("""SELECT count(*) FROM raw."list_distribitor";""")
    print(cursor.fetchone())

    update_tb_temp = """
        --update region
        update raw."list_distribitor" a set region_id = b.region_id
        from orgs_relationship.orgs_region b
        where a.region = b.region_name and a.org_owner_uuid = b.org_owner_uuid and a.region_id = '' and a.region <> '';

        -- update address nếu address_type = 'shipping,billing' / address_type = '' khi nào ko cần insert hoặc update address
        update raw."list_distribitor" a set shipping_address = b.address1, street = b.street, ward = b.ward, district = b.district, province = b.province, ward_uuid = b.ward_uuid, district_uuid = b.district_uuid, province_uuid = b.province_uuid
        from organization b 
        where a.dis_uuid = b.uuid and address_type = 'shipping,billing' and a.ward_uuid = '' and a.district_uuid = '' and a.province_uuid = '';

        -- update phone
        update raw."list_distribitor" a set phone = b.phone
        from organization b
        where a.phone = '' and a.dis_uuid = b.uuid;

        --update email
        update raw."list_distribitor" a set email = b.email
        from organization b
        where a.email = '' and a.dis_uuid = b.uuid;

        --update payment_term
        update raw."list_distribitor" a set payment_term_id = b.uuid
        from order_payment_terms b
        where a.payment_term_id = '' and a.payment_terms = b."payment_terms_VN";

        update raw."list_distribitor" ghx set sup_uuid = xyz.sup_uuid
        from (
            select dis_uuid, string_agg(sup_uuid,';') as sup_uuid from (
                select a.dis_uuid,a.sup_name, b.uuid as sup_uuid from (
                    select dis_uuid, regexp_split_to_table(sup_name,';') as sup_name from raw."list_distribitor" where sup_name <> ''
                ) a left join organization b
                on b.synced::boolean = true and a.sup_name = b.name
            ) abc
            group by dis_uuid
        ) as xyz
        where ghx.dis_uuid = xyz.dis_uuid;
    """
    cursor.execute(update_tb_temp)
    conn.commit()

    show_tb = """select * from raw."list_distribitor" 
                where (region_id = '' and region <> '') or ((user_id = '' or member_id = '') and salesman <> '') 
                or (orig_address <> '' and (ward_uuid = '' or district_uuid = '' or province_uuid = ''));"""
    cursor.execute(show_tb)
    records = cursor.fetchall()
    if len(records) == 0:
        for row in records:
            print(row)

        update_tb = """
                update orgs_relationship.orgs_distributor a set noted = dc_notes,source = b.source
                from raw."list_distribitor" b
                where a.org_owner_uuid = b.org_owner_uuid and a.dis_uuid = b.dis_uuid;

                update orgs_relationship.orgs_distributor a set dis_code = b.dis_code
                from raw."list_distribitor" b
                where a.org_owner_uuid = b.org_owner_uuid and a.dis_code = b.dis_code and b.dis_code <> '';

                update orgs_relationship.orgs_distributor a set dis_name = b.dis_name
                from raw."list_distribitor" b
                where a.org_owner_uuid = b.org_owner_uuid and a.dis_name = b.dis_name and b.dis_name <> '';

                update orgs_relationship.orgs_distributor a set region = b.region
                from raw."list_distribitor" b
                where a.org_owner_uuid = b.org_owner_uuid and a.dis_uuid = b.dis_uuid and b.region <> '';

                update orgs_relationship.orgs_distributor a set sale_man = b.salesman, sale_id_new = b.user_id, "sale_orgMemberId" = b.member_id
                from raw."list_distribitor" b
                where a.org_owner_uuid = b.org_owner_uuid and a.dis_uuid = b.dis_uuid and b.salesman <> '';

                update orgs_relationship.orgs_distributor a set email = b.email
                from raw."list_distribitor" b
                where a.org_owner_uuid = b.org_owner_uuid and a.dis_uuid = b.dis_uuid and b.email <> '';

                update orgs_relationship.orgs_distributor a set phone = b.phone
                from raw."list_distribitor" b
                where a.org_owner_uuid = b.org_owner_uuid and a.dis_uuid = b.dis_uuid and b.phone <> '';

                update orgs_relationship.orgs_distributor a set payment_terms = b.payment_terms
                from raw."list_distribitor" b
                where a.org_owner_uuid = b.org_owner_uuid and a.dis_uuid = b.dis_uuid and b.payment_terms <> '';

                update orgs_relationship.orgs_distributor a set shipping_address = b.shipping_address, shipping_street = b.street, shipping_ward = b.ward, shipping_district = b.district, shipping_province = b.province, shipping_ward_uuid = b.ward_uuid, shipping_district_uuid = b.district_uuid, shipping_province_uuid = b.province_uuid
                from raw."list_distribitor" b 
                where a.org_owner_uuid = b.org_owner_uuid and a.dis_uuid = b.dis_uuid and b.shipping_address <> '';
            """
        cursor.execute(update_tb)
        conn.commit()

        insert_tb = """
            insert into orgs_relationship.orgs_distributor (
            "hs_id","org_owner_name","org_owner_uuid","source","orig_dis_uuid",
            "orig_dis_name","orig_dis_code","dis_uuid","dis_name","dis_code","Distributor_Customers_Code","noted", region, sale_man, sale_id_new, "sale_orgMemberId", email, phone,
            shipping_address, shipping_street, shipping_ward, shipping_district, shipping_province, shipping_ward_uuid, shipping_district_uuid, shipping_province_uuid,"is_cleansing","payment_terms")
            SELECT 
            a."hs_id_direct" as "hs_id",a."org_owner_name",a."org_owner_uuid",a."source","dis_uuid",
            "dis_name","dis_code","dis_uuid","dis_name","dis_code","dis_code" as "Distributor_Customers_Code","dc_notes",a.region, salesman, user_id, member_id, a.email, a.phone,
            shipping_address, street, ward, district, province, ward_uuid, district_uuid, province_uuid,true::boolean as "is_cleansing", "payment_terms"
            FROM raw."list_distribitor" a
            where hs_id_direct <> '' and (dis_uuid not in (select dis_uuid from orgs_relationship.orgs_distributor) or a."org_owner_uuid" not in (select "org_owner_uuid" from orgs_relationship.orgs_distributor));
        """
        cursor.execute(insert_tb)
        conn.commit()

        release_list_distributor(connection, database)
    else:
        dag.log.info('Do not have data list distributor!')
    cursor.close()

def release_list_distributor(connection, database): # release list customer_
    hook = PostgresHook({}, connection = connection)
    hook.database = database
    conn = hook.get_conn()
    cursor = conn.cursor()

    create_tb_temp = """DROP TABLE IF EXISTS orgs_relationship.release_distributor_temp;

        create table orgs_relationship.release_distributor_temp (uuid varchar default '', "value" json DEFAULT '{{}}'::json,"action" varchar default '',"synced" boolean default false,"environment" varchar default '',created_by text DEFAULT inet_client_addr(),"query_condition" varchar default '');

        insert into orgs_relationship.release_distributor_temp (uuid, "value", action, synced, environment, created_by, query_condition)
        select distinct on (z."orgId", z."disId",row_to_json(z.*)::text) z."disId" as uuid, row_to_json(z.*) as "value",'{action}'::text as "action",'false'::boolean as "synced",''::text as "environment", inet_client_addr() as "created_by" ,''::text as "query_condition"
        from (
            select "org_owner_uuid"::text as "orgId"
            ,"dis_uuid" as "disId"
            ,json_build_object(
            --'vendorIds', string_to_array("sup_uuid", ';'),
            'distributorId', "dis_code",
            'distributorName',"dis_name"
            ,'phone', "phone"
            ,'secondaryPhone', "second_phone"
            ,'email', CASE WHEN "email" like '%;%' THEN left("email",position(';' in "email")-1) ELSE "email" END
            ,'region', "region_id"
            ,'paymentTerms', "payment_term_id"
            ,'currency','VND'
            ,'shippingAddresses', address_group::json
            ,'billingAddresses',  address_group::json
            ,'internalCompanyCode', int_comp_code
            ,'internalCompanyName', int_comp_name
            ) as "detail"
            ,case when "user_id" <> '' then 
            json_build_object(
            'orgId',"org_owner_uuid"
            ,'userId',"user_id"
            ,'orgMemberId',"member_id"
            ) 
            else null end as "salesSupervisor"
            from raw."list_distribitor" a
            LEFT JOIN (
            select hs_id_direct, json_agg(case when ward_uuid_release <> '' then json_build_object('street', street_release, 'wardId', ward_uuid_release, 'districtId', district_uuid_release, 'cityId', province_uuid_release,'countryId',  "countryId" ) 
                            else null end) as address_group
            from (
            select hs_id_direct
            ,case when a.ward_uuid <> '' and a.district_uuid <> '' then a.street else a.street end as street_release
            ,case when a.ward_uuid <> '' and a.district_uuid <> '' then a.ward_uuid else a.ward_uuid end as ward_uuid_release
            ,case when a.ward_uuid <> '' and a.district_uuid <> '' then a.district_uuid else a.district_uuid end as district_uuid_release
            ,case when a.ward_uuid <> '' and a.district_uuid <> '' then a.province_uuid else a.province_uuid end as province_uuid_release
            ,case when a.ward_uuid <> '' and a.district_uuid <> '' then 'loc_6b87efa7-f7bd-4b24-aced-79276f24f8b2'::text else a.country_uuid end as "countryId"
            from raw."list_distribitor" a
            ) c
            group by hs_id_direct 
            ) as s ON a.hs_id_direct = s.hs_id_direct
            
        ) z;

        update orgs_relationship.release_distributor_temp set value = (replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(value::text, '"distributorId" : "", ',''),'"distributorName" : "", ',''),'"phone" : "", ',''),'"email" : "", ',''),'"vendorIds" : [], ',''),'"secondaryPhone" : "", ',''),'"paymentTerms" : "", ',''),'"region" : "", ',''),', "shippingAddress" : [null]',''),', "billingAddress" : [null]',''),',"salesSupervisor":null',''),',"internalCompanyCode" : ""',''),',"internalCompanyName" : ""',''))::json;
        """.format(action = default_args['action'])
    cursor.execute(create_tb_temp)
    conn.commit()

    lst = ["qc","uat"]
    for x in lst:
        from prepare_release import give_data_into_queue_sales_setting,invoke_loader_api,check_amount
        give_data_into_queue_sales_setting(connection, database,'release_distributor_temp',x,'distributor','distributor')
        invoke_loader_api('distributor','distributor','org-distributor',x)
        for row in check_amount(connection, 'bluesky_release', default_args["dk"],'distributor','distributor'):
            env = row[1]
            status = row[2]
            while (env == x and (status == '' or status == None)):
                status = [status_tuple[2] for status_tuple in check_amount(connection, 'bluesky_release', default_args["dk"], 'vendor', 'vendor')]
                if None in status:
                    status = None
                else:
                    status = 'pass'
                print(check_amount(connection, 'bluesky_release', default_args["dk"],'distributor','distributor'))
            print(check_amount(connection, 'bluesky_release', default_args["dk"],'distributor','distributor'))
    cursor.close()

with DAG(
    dag_id="list_distributor",
    default_args=default_args,
    start_date=datetime(2023,11,15),
    schedule=None,
    schedule_interval=None,
    catchup=False,
) as dag:
    task1 = PythonOperator(
        task_id = 'list_distributor',
        python_callable=list_distributor,
        op_kwargs={
            'connection': c,
            'database': default_args['database']
        }
    )

    task1 