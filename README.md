# PostgreSQL — итерационные запросы

Portable GUI-утилита для Linux, предназначенная для длительных запросов к PostgreSQL, включая standby, где выполнение может прерываться ошибкой SQLSTATE `40001` (`canceling statement due to conflict with recovery`). Утилита умеет разбивать подходящие запросы на блоки, повторять незавершённый блок после переподключения, сохранять прогресс и записывать результат в TXT.

## 1. Запуск portable-версии

Целевая сборка в GitHub Actions: **Astra Linux 1.8, x86_64**. Сборка выполняется в контейнере Debian 12 через PyInstaller. Проверка на реальной Astra Linux обязательна перед эксплуатацией: portable-файл не является полностью статическим и зависит от совместимости системных библиотек.

1. Скачайте артефакт `PgIterativeGui-AstraLinux-1.8-x86_64` из завершённого workflow.
2. Распакуйте файл `PgIterativeGui` в доступную вам папку.
3. При необходимости дайте право запуска:

   ```bash
   chmod +x PgIterativeGui
   ./PgIterativeGui
   ```

Файл `PgIterativeGui.sha256` содержит контрольную сумму. Проверка:

```bash
sha256sum -c PgIterativeGui.sha256
```

Результаты, профили и checkpoint создаются рядом с исполняемым файлом, поэтому у пользователя должно быть право записи в эту папку.

## 2. Запуск из исходников

Требуются Linux, Python 3 с Tkinter и зависимость `psycopg[binary]`.

```bash
cd pg_iterative_gui
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
./run.sh
```

Если Tkinter отсутствует, в системе нужен пакет `python3-tk`. На машине без административных прав используйте portable-сборку.

## 3. Сборка через GitHub Actions

1. Создайте репозиторий и загрузите в его корень `.github/` и `pg_iterative_gui/`.
2. Откройте **Actions → Build portable for Astra Linux 1.8 → Run workflow**.
3. Workflow установит build-зависимости, соберёт onefile-исполняемый файл, запустит тесты и сформирует SHA-256.
4. После успеха скачайте артефакт. Срок хранения в workflow — 14 дней.
