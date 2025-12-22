Сервисы

В директории services/ добавлены следующие сервисы:

services/
├─ pipeline-apid/
├─ shard-splitter/
├─ shard-worker/
└─ mysql-sender/

Каждый сервис представляет собой самостоятельное приложение и имеет единообразную структуру:

<service-name>/
├─ Dockerfile        # Описание сборки Docker-образа сервиса
├─ entrypoint.sh     # Стартовый скрипт контейнера, инициализация окружения
├─ main.py           # Основная логика сервиса
└─ requirements.txt  # Python-зависимости сервиса

Docker Compose конфигурации

Для каждого сервиса добавлены отдельные конфигурации Docker Compose:

docker-compose/
├─ pipeline-apid.yml
├─ shard-splitter.yml
├─ shard-workers.yml
└─ mysql-sender.yml
