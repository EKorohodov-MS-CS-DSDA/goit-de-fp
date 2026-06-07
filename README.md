# Data Engineering - Final Project
## Part 1
### Виконано: 
1. Читання даних з таблиці athlete_event_results та запис у Kafka топік athlete_event_results_ek_1 
2. Читання фізичних показників атлетів з таблиці olympic_dataset.athlete_bio
3. Чистку даних 
4. Об'єднання даних за athlete_id
5. Запис середніх значень зросту та ваги атлетів відповідно до виду спорту, типу медалі, статі, країни.
6. Відправка результатів у Kafka топік athlete_event_results_aggregates_ek_1 та у таблицю athlete_event_results_aggregates_ek_1

### Файли:
Читання з mysql таблиці athlete_event_results та запис у топік (п.1):
* mysql_to_kafka.py

Обробка стрімінга (п. 2-6):
* stream_processor.py

Конфігураційні значення:
* configs.py

Перевірка топіків та таблиці:
* consumer_input_topic.py
* consumer_output_topic.py (Should have used just one but with a topic name parameter)
* check_mysql.py

Операційні скріпти:
* create_topics.py
* delete_topics.py
* drop_table.py

## Part 2
Виконано:

1. Написати landing_to_bronze.py
* Зчитування csv з ftp сервера
* Запис у вигляді таблиці parquet у локальну папку bronze
2. Написати bronze_to_silver.py
* Зчитування таблиці з папки bronze
* Чистку даних
* Запис у таблицю у папці silver
3. Написати silver_to_gold.py
* Зчитування таблиці з папки silver
* Приведення данних до необхідної форми (об'єднання, середні, timestamp)
* Запис у таблицю у папці gold
4. Написати project_solution.py
* Імплементація DAG для послідовного запуску попередніх файлів