# Redash — локальный стенд семинара 10

## Запуск

Из этой директории:

```bash
docker compose up -d
docker compose ps -a
```

Открыть http://localhost:5001 и создать администратора в мастере первого запуска.
Сервис `init` создаёт служебную схему до запуска приложения и заканчивает работу
с кодом 0 — состояние `Exited (0)` для него нормально. Повторный запуск не удаляет данные.

При необходимости изменить порт или настройки: скопировать `.env.example` в `.env`
до первого запуска. Секреты в примере демонстрационные; HTTP слушает только localhost.
Не менять ключ шифрования после сохранения подключений: Redash шифрует их этим ключом.

## Подключить учебную PostgreSQL

Settings → Data Sources → New Data Source → PostgreSQL:

- Name: `Интернет-магазин`.
- Host: `host.docker.internal`; Port: `5432`.
- Database: `postgres`; User: `postgres`; Password: `postgres`.
- SSL: Disable для учебного стенда.
- Save → Test Connection.

Встроенный сервис `postgres` хранит настройки самого Redash, а не таблицы магазина.
Учебная БД должна быть запущена отдельно и публиковать порт 5432.

Проверочный запрос: `SELECT count(*) FROM business.purchases;`.

## Диагностика и остановка

```bash
docker compose logs --tail=100 init server adhoc_worker
docker compose down
```

Настройки, запросы и борды сохраняются в named volume `postgres-data`.
Не добавляйте `-v` к `down`, если нужно сохранить их.

## Состав и источники

Redash 26.9.0, PostgreSQL 17 и Redis 7. Все очереди официальной конфигурации
обслуживаются отдельными workers. Образ Redash поддерживает amd64 и arm64.
Версия закреплена; при обновлении существующей установки нужны миграции по инструкции Redash.

- [Официальная Compose-конфигурация](https://github.com/getredash/setup/blob/master/data/compose.yaml).
- [Релиз 26.9.0](https://github.com/getredash/redash/releases/tag/v26.9.0).

Проверено: `docker compose config`. Полный запуск контейнеров в рамках подготовки не выполнялся.
