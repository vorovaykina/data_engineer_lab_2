import clickhouse_connect

def test():
    try:
        client = clickhouse_connect.get_client(
            host='localhost',
            port=8123,
            username='admin',
            password='admin123'
        )
        result = client.query('SELECT version()')
        print(f"Подключение к ClickHouse успешно")
        print(f"Версия ClickHouse: {result.result_rows[0][0]}")
        return True
    except Exception as e:
        print(f"Ошибка подключения: {e}")
        return False

if __name__ == "__main__":
    test()