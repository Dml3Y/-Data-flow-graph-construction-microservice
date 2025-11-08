# Сервис построения графа потоков данных
Data flow graph construction microservice using knowledge space api.

Сервис формирует диаграмму потоков данных, перестраивает диаграмму в соответствии с выбранными 
пользователем фильтрами, поддерживает разные уровни детализации диаграммы, при нажатии на поток 
данных визуализирует в виде таблицы связанные с ним объекты.

Для первого уровня графа нужно передать обязательные параметры.
Для второго уровня требуется, кроме обязательных параметров, передать uuid выделяемого объекта objectUuid, 
а также uuid созданной или уже существующей диаграммы diagramUuid.
Чтобы вернуться на первый уровень, требуется передать обязательные параметры, а также uuid созданной или 
уже существующей диаграммы diagramUuid.

## API

* Метод: POST
* Путь: /generate-graph
* Порт по умолчанию: 8000
* Тело запроса:

```
{
    "projectUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "modelUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "datasetUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "graphModelUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "folderUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "indicatorIntSolUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "indicatorGrDataUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "indicatorIntPatUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "indicatorDelDataUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "indicatorSourceSysUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "indicatorDestinationSysUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "indicatorGraphTriggerUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "objectGraphTriggerUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "datasetGraphTriggerUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "sourceClassRelationUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "destinationClassRelationUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "classFlowUnionObjectUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "parentFolderFlowUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "classLinkFlowUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "diagramName": "GraphTest2025",
    "classFlowObjectUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000"
    "objectUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "diagramUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "objectRequestUuid": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "identifierRequest": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "identifierRequestType": "01efb613-b442-f4d3-9dfa-00b15c0c4000",
    "filter": "|||0"
}
```

* Параметры:

     * projectUuid - Uuid проекта
     * modelUuid - Модель
     * datasetUuid - Датасет
     * graphModelUuid - Модель Тест SA Интеграции
     * folderUuid - Папка в модели Граф потоков данных
     * indicatorIntSolUuid - Индикатор Integration solution
     * indicatorGrDataUuid - Индикатор Group of Data
     * indicatorIntPatUuid - Индикатор Integration pattern
     * indicatorDelDataUuid - Индикатор Удален? (интеграции)
     * indicatorSourceSysUuid - Индикатор Source System
     * indicatorDestinationSysUuid - Индикатор Target System
     * indicatorGraphTriggerUuid - Индикатор для триггера графа
     * objectGraphTriggerUuid - Объект для триггера графа
     * datasetGraphTriggerUuid - Датасет для триггера графа
     * sourceClassRelationUuid - Класс связи для объектов регистра, отправитель
     * destinationClassRelationUuid - Класс связи для объектов регистра, получатель
     * classFlowUnionObjectUuid - Класс для создания объекта объединяющего потоки
     * parentFolderFlowUuid - Uuid Папки для хранения объекта объединяющего потоки
     * classLinkFlowUuid - Класс для привязки объекта объединяющего потоки с объектами реестра
     * classFlowObjectUuid - Класс Интеграция (поток данных)
     * identifierRequest - Идентификатор Заявка (заявка импорта)

* Необязательные параметры:

     * diagramName - Имя диаграммы
     * centerX - Центральный X Графа
     * centerY - Центральный Y Графа
     * minDistance - Горизонтальный интервал для масштаба
     * objectWidth - Ширина объекта
     * objectHeight - Высота объекта
     * minAngle - Минимальный градус угла для разделения линий для улучшения читаемости
     * maxIter - Кол-во итераций для смещений для улучшения читаемости
     * scaleFactorAmp - Множитель масштабирования, рекомендуется уменьшать для больших графов
  
* Опциональные параметры:

     * ksUrl - Url KS
     * objectUuid - Для 2 уровня графа, если отсутствует, то генерируется 1 уровень
     * diagramUuid - Обязателен для перезаписи диаграммы
     * filter - Фильтрация графа вида "|||0", "System|Integration pattern|Data entity|Удален? (интеграции)"
     * objectRequestUuid - Объект Заявки
     * identifierRequestType - Идентификатор Новая/Изменяется (заявка импорта)

* Ответ:
     * Код 201, либо код ошибки

## Требования

* Python 3.13.1

## Установка

1. `git clone https://github.com/Dml3Y/-Data-flow-graph-construction-microservice.git`
2. `python -m venv .venv`
3. Запуск виртуальной среды:
  - Windows, PowerShell: `.\.venv\Scripts\Activate.ps1`
  - Windows, командная строка: `.\.venv\Scripts\activate.bat`
  - Linux: `source .venv/Scripts/activate`
4. `pip install -r requirements.txt`

## Запуск локально

1. `C:\dev-ks\venv\Scripts\Activate.ps1`
2. `cd src`
3. `uvicorn server:app --host 0.0.0.0 --reload`

* В Postman: Выбрать метод запроса POST и ввести URL API: http://0.0.0.0:8000/generate-graph, далее:
    
     * Во вкладке Body ввести JSON для отправки на сервер.

## Порт запуска по умолчанию
8000

## Переменные окружения

* Для работы скрипта требуются следующие переменные окружения:

     * KS_SRV_URL - базовый url KS, если URL для сервиса не передается
     * KS_SRV_LOGIN - имя пользователя аккаунта KS
     * KS_SRV_PASSWORD - пароль от аккаунта KS.
(для каждого проекта, где запускается скрипт, необходимо дать доступ указанному пользователю)


Проект был выполнен под руководством Smart Architects (СПБ) на базе api Knowledge Space. Вырезаны части связанные с контейнерами, работой девопса,
сертификации и представлен, как проект в портфолио.

