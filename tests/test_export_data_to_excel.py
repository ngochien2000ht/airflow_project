from dags.common.release_utils import HotseaOperations


def main():
    # Mock data
    ops = HotseaOperations("pg_standardized")
    schema = 'raw'
    table = 'orgs_customer_breaking_address'
    path = 'data_export'
    filename = 'test_file.xlsx'
    sheet_name = 'org'

    ops.export_data_to_excel(schema, table, path, filename,sheet_name)


if __name__ == '__main__':
    main()