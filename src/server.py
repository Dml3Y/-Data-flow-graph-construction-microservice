import itertools
import json
import logging
import math
import os
import time
import traceback
import uuid
from collections import defaultdict
from typing import Dict, Any, List, Optional, Final

import networkx as nx
import requests
import uvicorn
from fastapi import FastAPI, HTTPException, status, Request as HTTPRequest
from pydantic import BaseModel
from tenacity import retry, stop_after_attempt, wait_fixed

from logger_config import (
    logger,
    log_startup,
    log_request_start,
    log_request_end,
    log_api_call
)

app = FastAPI()

REQUEST_TIMEOUT: Final[int] = 10  # seconds


# Middleware для обработки запросов
@app.middleware("http")
async def logging_middleware(http_request: HTTPRequest, call_next):
    start_time = time.time()
    request_id = await log_request_start(http_request)
    response = None

    try:
        # Основной вызов к next-прослойке
        response = await call_next(http_request)
    except Exception as e:
        # Лог ошибок, если что-то пошло не так внутри call_next
        duration = time.time() - start_time
        logger.error(
            "Request processing failed",
            exc_info=True,
            extra={
                "request_id": request_id,
                "duration": round(duration, 3),
                "error": str(e)
            }
        )
        # Прокидываем дальше, чтобы FastAPI сформировал 500
        raise
    # Здесь мы уверены, что, либо получили response, либо упали выше
    # Лог окончания и flush делаем в любом случае, когда есть response
    if response:
        duration = time.time() - start_time
        log_request_end(
            request_id,
            response.status_code,
            {"duration": round(duration, 3)}
        )
        logger.debug(
            "Request processing finalized",
            extra={
                "request_id": request_id,
                "final_status": "completed"
            }
        )
        # Принудительный сброс буферов логгера
        for handler in logger.handlers:
            handler.flush()

    return response


@app.on_event("startup")
async def startup_event():
    log_startup()


# Environment variables
KS_SRV_URL = os.getenv('KS_SRV_URL', '') + "/api"
KS_SRV_LOGIN = os.getenv('KS_SRV_LOGIN', '')
KS_SRV_PASSWORD = os.getenv('KS_SRV_PASSWORD', '')


class Request(BaseModel):
    projectUuid: str
    modelUuid: str
    datasetUuid: str
    graphModelUuid: str
    folderUuid: str
    indicatorIntSolUuid: str
    indicatorGrDataUuid: str
    indicatorIntPatUuid: str
    indicatorDelDataUuid: str
    indicatorSourceSysUuid: str
    indicatorDestinationSysUuid: str
    indicatorGraphTriggerUuid: str
    objectGraphTriggerUuid: str
    datasetGraphTriggerUuid: str
    sourceClassRelationUuid: str
    destinationClassRelationUuid: str
    classFlowUnionObjectUuid: str
    parentFolderFlowUuid: str
    classLinkFlowUuid: str
    classFlowObjectUuid: str
    identifierRequest: str
    # Default values
    diagramName: str = "GraphTest25_03_13"
    centerX: float = 2340
    centerY: float = 1651
    minDistance: float = 0.0
    objectWidth: float = 50.0
    objectHeight: float = 20.0
    ksUrl: str = ""
    minAngle: float = 15.0
    maxIter: int = 100
    scaleFactorAmp: float = 0.2
    objectUuid: str = None
    diagramUuid: str = None
    filter: str = "|||0"
    objectRequestUuid: str = None
    identifierRequestType: str = None


# Receive token function
@retry(stop=stop_after_attempt(3), wait=wait_fixed(1))
def getToken(request_id: str) -> str:
    """Аутентификация и получение токена"""
    func_name = "getToken"
    url = KS_SRV_URL + "/auth/login"
    payload = {
        "login": KS_SRV_LOGIN,
        "password": KS_SRV_PASSWORD
    }

    logger.info(
        "Starting authentication",
        extra={
            "request_id": request_id,
            "function": func_name,
            "url": url
        }
    )

    try:
        start_time = time.time()
        response = requests.post(url, json=payload, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "auth_login",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        # Проверяем HTTP-статус
        response.raise_for_status()
        # Проверяем, что вернулся JSON
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            # логируем, чтобы можно было потом посмотреть «чего там прислали»
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        if not response_data.get('token'):
            logger.error(
                "Authentication failed: No token in response",
                extra={"request_id": request_id, "function": func_name}
            )
            raise ValueError("Authentication failed")

        logger.info(
            "Token acquired successfully",
            extra={"request_id": request_id, "function": func_name}
        )
        return response_data['token']

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10
            }
        )
        raise
    except requests.exceptions.HTTPError as e:
        logger.error(
            "HTTP Error during authentication",
            extra={
                "request_id": request_id,
                "function": func_name,
                "status_code": e.response.status_code,
                "response": e.response.text[:200],
                "url": url
            }
        )
        raise
    except Exception as e:
        logger.error(
            "Unexpected authentication error",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e)
            }
        )
        raise


def escape(str_xml: str):
    """Функция экранирования специальных символов в строковых атрибутах"""
    str_xml = str_xml.replace("&", "&amp;")
    str_xml = str_xml.replace("<", "&lt;")
    str_xml = str_xml.replace(">", "&gt;")
    str_xml = str_xml.replace("\"", "&quot;")
    str_xml = str_xml.replace("'", "&apos;")
    return str_xml


def getObjectsDetails(
        class_uuid: str,
        model_uuid: str,
        dataset_uuid: str,
        indicator_intsol_uuid: str,
        indicator_grdata_uuid: str,
        indicator_intpat_uuid: str,
        indicator_deldata_uuid: str,
        indicator_sourcesys_uuid: str,
        indicator_destinationsys_uuid: str,
        source_class_relation_uuid: str,
        destination_class_relation_uuid: str,
        project_uuid: str,
        token: str,
        request_id: str,
        identifier_request: str,
        object_request_uuid=None,
        identifier_request_type=None
):
    """Получение данных объектов и определение связей"""
    func_name = "getObjectsDetails"
    url = KS_SRV_URL + "/objects/get"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid
    }
    payload = {
        "classesUuids": [class_uuid],
        "modelUuid": model_uuid,
        "withRelations": True,
        "withIndicators": True,
        "exactOrder": False
    }

    logger.info(
        "Starting objects details retrieval",
        extra={
            "request_id": request_id,
            "function": func_name,
            "project_uuid": project_uuid
        }
    )

    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "get_objects_details",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        # Сбор базовых данных объектов
        results = []
        for obj in response_data.get('data', []):
            relations = {
                'source': None,
                'destination': None
            }

            # Проверка для заявки
            bIs = False
            if object_request_uuid:
                for relation in obj.get('relations', []):
                    if relation['relatedSourceUuid'] == object_request_uuid:
                        bIs = True
                        # print("bIs found True: ", bIs)
                if bIs is True:
                    # Обработка связей
                    for relation in obj.get('relations', []):
                        if relation['relatedDestinationUuid'] == obj['uuid']:
                            if relation['classesRelationUuid'] == source_class_relation_uuid:
                                relations['source'] = relation['relatedSourceUuid']
                                obj['orig_source'] = relations['source']
                        if relation['relatedSourceUuid'] == obj['uuid']:
                            if relation['classesRelationUuid'] == destination_class_relation_uuid:
                                relations['destination'] = relation['relatedDestinationUuid']
                    # If orig_source is still missing, skip the item
                    if 'orig_source' not in obj:
                        logging.warning(f"Skipping object {obj['uuid']} due to missing orig_source")
                        continue
            else:
                # Обработка связей
                for relation in obj.get('relations', []):
                    if relation['relatedDestinationUuid'] == obj['uuid']:
                        if relation['classesRelationUuid'] == source_class_relation_uuid:
                            relations['source'] = relation['relatedSourceUuid']
                            obj['orig_source'] = relations['source']
                    if relation['relatedSourceUuid'] == obj['uuid']:
                        if relation['classesRelationUuid'] == destination_class_relation_uuid:
                            relations['destination'] = relation['relatedDestinationUuid']
                # If orig_source is still missing, skip the item
                if 'orig_source' not in obj:
                    logging.warning(f"Skipping object {obj['uuid']} due to missing orig_source")
                    continue

            if relations['source'] and relations['destination']:
                results.append({
                    "name": escape(obj['name']),
                    "uuid": obj['uuid'],
                    "relatedSourceUuid": relations['source'],
                    "relatedDestinationUuid": relations['destination'],
                })

        if not results:
            logging.error(f"No valid objects received")
            return None

        # Определение цепочки обработчиков индикаторов
        if object_request_uuid:
            indicator_processors = [
                (indicator_sourcesys_uuid, 'relatedSourceName', 'value', ""),
                (indicator_destinationsys_uuid, 'relatedDestinationName', 'value', ""),
                (indicator_intsol_uuid, 'integrationSolution', 'uuid', ""),
                (indicator_intsol_uuid, 'integrationUuid', 'value', ""),
                (indicator_grdata_uuid, 'groupOfData', 'uuid', ""),
                (indicator_grdata_uuid, 'groupUuid', 'value', ""),
                (indicator_intpat_uuid, 'integrationPattern', 'uuid', ""),
                (indicator_deldata_uuid, 'deletedData', 'boolean', False),
                (identifier_request, 'identifierRequest', 'boolean', False),
                (identifier_request_type, 'identifierRequestType', 'uuid', "")
            ]
        else:
            indicator_processors = [
                (indicator_sourcesys_uuid, 'relatedSourceName', 'value', ""),
                (indicator_destinationsys_uuid, 'relatedDestinationName', 'value', ""),
                (indicator_intsol_uuid, 'integrationSolution', 'uuid', ""),
                (indicator_intsol_uuid, 'integrationUuid', 'value', ""),
                (indicator_grdata_uuid, 'groupOfData', 'uuid', ""),
                (indicator_grdata_uuid, 'groupUuid', 'value', ""),
                (indicator_intpat_uuid, 'integrationPattern', 'uuid', ""),
                (indicator_deldata_uuid, 'deletedData', 'boolean', False),
                (identifier_request, 'identifierRequest', 'boolean', False)
            ]

        logger.info(
            "Fetching indicators data list",
            extra={
                "request_id": request_id,
                "function": func_name,
                "dataset_uuid": dataset_uuid,
            }
        )
        # Последовательная обработка индикаторов
        for indicator_uuid, field_name, value_type, default_value in indicator_processors:
            results = fetchIndicatorData(
                dataset_uuid=dataset_uuid,
                objects_uuids=results,
                indicator_uuid=indicator_uuid,
                model_uuid=model_uuid,
                project_uuid=project_uuid,
                token=token,
                field_name=field_name,
                value_type=value_type,
                default_value=default_value,
                request_id=request_id
            )
            if not results:
                logging.error(f"Failed to process indicator: {field_name}")
                return None

        # Фильтрация по currentFlow, если object_request_uuid не задан
        if object_request_uuid is None:
            results = [item for item in results if item.get('identifierRequest') == False]

        print("results:", results)

        logger.info(
            "Data lists retrieved",
            extra={
                "request_id": request_id,
                "function": func_name,
            }
        )

        # 3. Возвращаем результаты
        # print("results:", results)
        logger.info(
            "Objects details retrieved",
            extra={
                "request_id": request_id,
                "function": func_name,
                "objects_processed": len(results),
                "duration": round(duration, 3)
            }
        )
        return results

    except requests.exceptions.Timeout:
        logging.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


def fetchIndicatorData(
        dataset_uuid: str,
        objects_uuids: List[Dict],
        indicator_uuid: str,
        model_uuid: str,
        project_uuid: str,
        token: str,
        field_name: str,
        value_type: str,
        default_value: str,
        request_id: str
) -> List[Dict]:
    """Получение списка данных"""
    func_name = "fetchIndicatorData"
    if not objects_uuids:
        return []

    url = KS_SRV_URL + "/data/get-list"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid
    }

    logger.debug(
        "Fetching indicator data list",
        extra={
            "request_id": request_id,
            "function": func_name,
            "dataset_uuid": dataset_uuid,
            "objects_count": len(objects_uuids)
        }
    )

    try:
        # Создаем список UUID из объектов
        uuid_list = [obj['uuid'] for obj in objects_uuids]
        payload = {
            "datasetsUuids": [dataset_uuid],
            "objectsUuids": uuid_list,
            "indicatorsUuids": [indicator_uuid],
            "modelUuid": model_uuid,
            "withEntityName": True
        }
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "fetch_indicator_data",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        if not response_data.get('data'):
            logger.warning(
                "Empty response data",
                extra={
                    "request_id": request_id,
                    "function": func_name
                }
            )
            return []
    except Exception as e:
        logger.error(
            f"Error fetching {field_name}: {str(e)}",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e)
            }
        )
        response_data = None

    # Установка значений по умолчанию
    for obj in objects_uuids:
        obj[field_name] = default_value

    # Обработка успешного ответа
    if response_data and 'data' in response_data:
        for item in response_data['data']:
            for obj in objects_uuids:
                if obj['uuid'] == item['o']:
                    try:
                        value_data = item['v'].get('data')
                        if value_type == 'uuid':
                            obj[field_name] = response_data.get('uuidValues', {}).get(value_data, default_value)
                        elif value_type == 'boolean':
                            # Преобразуем строку в boolean, если необходимо
                            if isinstance(value_data, str):
                                obj[field_name] = value_data.lower() == 'true'
                            else:
                                obj[field_name] = bool(value_data)
                        else:
                            obj[field_name] = value_data if value_data is not None else default_value
                    except requests.exceptions.Timeout:
                        logging.error(
                            "Request timed out",
                            extra={
                                "request_id": request_id,
                                "function": func_name,
                                "timeout": 10,
                                "url": url
                            }
                        )
                        return []
                    except KeyError:
                        obj[field_name] = default_value

    logger.debug(
        "Data list retrieved",
        extra={
            "request_id": request_id,
            "function": func_name,
            "items_count": len(objects_uuids)
        }
    )

    return objects_uuids


def addFirstLayer(
        project_uuid: str,
        diagram_uuid: str,
        token: str,
        request_id: str
):
    """Добавление базового слоя"""
    func_name = "addFirstLayer"
    url = KS_SRV_URL + "/shapes/save"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid
    }

    logger.info(
        "Adding first layer to diagram",
        extra={
            "request_id": request_id,
            "function": func_name,
            "diagram_uuid": diagram_uuid
        }
    )

    payload = {
        "data": [
            {
                "uuid": None,
                "diagramUuid": diagram_uuid,
                "isTemplate": False,
                "properties": {
                    "xml": "<mxCell id=\"default_layer\" value=\"Слой\" parent=\"0\"/>",
                    "index": 0
                },
                "reference": {
                    "type": "undefined"
                }
            }
        ]
    }
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "create_base_layer",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        if 'uuids' in response_data and len(response_data['uuids']) > 0:
            shape_uuid = response_data['uuids'][0]
            logger.info(
                "First layer created successfully",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "layer_uuid": shape_uuid
                }
            )
            # return shape_uuid
        else:
            logger.error(
                "Layer creation failed - no UUIDs in response",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "response": response.text[:200]
                }
            )
            # return None

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        # return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "API request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        # return None
    except KeyError as e:
        logger.error(
            "Missing key in response",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": f"KeyError: {str(e)}",
                "response_data": response_data
            }
        )
        # return None
    except Exception as e:
        logger.error(
            "Unexpected error creating layer",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        # return None


def createDiagram(
        diagram_name: str,
        folder_uuid: str,
        model_uuid: str,
        project_uuid: str,
        token: str,
        request_id: str
) -> Optional[str]:
    """Создание объекта-диаграммы в папке"""
    func_name = "createDiagram"
    url = KS_SRV_URL + "/models/create-model-node"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid
    }

    logger.info(
        "Creating object-diagram in folder",
        extra={
            "request_id": request_id,
            "function": func_name,
            "folder_uuid": folder_uuid,
            "diagram_name": diagram_name,
            "model_uuid": model_uuid
        }
    )

    payload = {
        "modelUuid": model_uuid,
        "name": diagram_name,
        "parentUuid": folder_uuid,
        "type": "diagram",
        "localNames": [
            {
                "code": "ru_RU",
                "name": diagram_name,
                "short": ""
            },
            {
                "code": "en_US",
                "name": diagram_name,
                "short": ""
            }
        ],
    }
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "create_diagram",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        diagram_uuid = response_data['referenceUuid']
        if diagram_uuid:
            logger.info(
                "Diagram created successfully",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "created_uuid": diagram_uuid,
                    "duration": round(duration, 3)
                }
            )
            addFirstLayer(project_uuid, diagram_uuid, token, request_id)
            return diagram_uuid
        else:
            logger.error(
                "Empty UUID in response",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "response": response.text[:200]
                }
            )
            return None

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


def getNodeName(
        nodes_uuids: List[dict],
        project_uuid: str,
        token: str,
        request_id: str
):
    """Получение имен нодов"""
    func_name = "getNodeName"
    url = KS_SRV_URL + "/objects/get"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid,
    }

    logger.info(
        "Starting node name retrieval",
        extra={
            "request_id": request_id,
            "function": func_name,
            "objects_count": len(nodes_uuids)
        }
    )

    payload = {
        "uuids": nodes_uuids,
        "withRelations": False,
        "withIndicators": False,
        "exactOrder": True
    }
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "get_node_name",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        nodes_names = []
        if response_data:
            for item in response_data.get('data', []):
                node_uuid = item['uuid']
                node_name = escape(item['name'])
                nodes_names.append(
                    {
                        'uuid': node_uuid,
                        'name': node_name
                    }
                )
            logger.info(
                "Nodes names processed successfully",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "nodes_names_count": len(nodes_names),
                    "duration": round(duration, 3)
                }
            )
            return nodes_names
        else:
            logger.info(
                "No data returned",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "response": response.text[:200]
                }
            )
            return None

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


def addShapes(
        diagram_uuid: str,
        project_uuid: str,
        model_uuid: str,
        token: str,
        shapes_data: List[dict],
        version: str,
        request_id: str
):
    """Добавление фигур"""
    func_name = "addShapes"
    url = KS_SRV_URL + "/shapes/save"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid,
    }

    logger.info(
        "Starting to add shapes",
        extra={
            "request_id": request_id,
            "function": func_name,
            "diagram_uuid": diagram_uuid,
            "shapes_count": len(shapes_data)
        }
    )

    objects_data = []
    for shape in shapes_data:
        # XML for each type
        if shape['shape_type'] == 'edge':
            if shape['direction'] == 'target':
                shape_xml = (f'<mxCell id="{shape['id']}" style="rounded=0;endArrow=classic;'
                             f'endSize=2.5;startSize=0;html=1;strokeWidth={shape['width']};'
                             f'strokeColor={shape['color']}" '
                             f'parent="default_layer" edge="1"><mxGeometry width="50" '
                             f'height="50" relative="1" as="geometry"><mxPoint x="{shape['x1']}" '
                             f'y="{shape['y1']}" as="sourcePoint"/>'
                             f'<mxPoint x="{shape['x2']}" y="{shape['y2']}" as="targetPoint"/><Array '
                             f'as="points">'
                             f'<mxPoint x="{shape['mid_x'] if shape['mid_x'] != "" else shape['x2']}" '
                             f'y="{shape['mid_y'] if shape['mid_y'] != "" else shape['y2']}" '
                             f'/></Array></mxGeometry></mxCell>')
            if shape['direction'] == 'both':
                shape_xml = (f'<mxCell id="{shape['id']}" style="rounded=0;endArrow=classic;'
                             f'startArrow=classic;html=1;startSize=2.5;endSize=2.5;'
                             f'strokeWidth={shape['width']};strokeColor={shape['color']}" '
                             f'parent="default_layer" edge="1"><mxGeometry width="50" '
                             f'height="50" relative="1" as="geometry"><mxPoint x="{shape['x1']}" '
                             f'y="{shape['y1']}" as="sourcePoint"/><mxPoint x="{shape['x2']}" '
                             f'y="{shape['y2']}" as="targetPoint"/><Array as="points">'
                             f'<mxPoint x="{shape['mid_x'] if shape['mid_x'] != "" else shape['x2']}" '
                             f'y="{shape['mid_y'] if shape['mid_y'] != "" else shape['y2']}" '
                             f'/></Array></mxGeometry></mxCell>')
            if shape['direction'] == 'source':
                shape_xml = (f'<mxCell id="{shape['id']}" style="rounded=0;startArrow=classic;'
                             f'startSize=2.5;endSize=0;html=1;strokeWidth={shape['width']};'
                             f'strokeColor={shape['color']}" '
                             f'parent="default_layer" edge="1"><mxGeometry width="50" '
                             f'height="50" relative="1" as="geometry"><mxPoint x="{shape['x1']}" '
                             f'y="{shape['y1']}" as="sourcePoint"/>'
                             f'<mxPoint x="{shape['x2']}" y="{shape['y2']}" as="targetPoint"/><Array '
                             f'as="points">'
                             f'<mxPoint x="{shape['mid_x'] if shape['mid_x'] != "" else shape['x2']}" '
                             f'y="{shape['mid_y'] if shape['mid_y'] != "" else shape['y2']}" '
                             f'/></Array></mxGeometry></mxCell>')
            shape_data = createEdgeShapeData(
                request_id=request_id,
                reference_uuid=diagram_uuid,
                shape_xml=shape_xml
            )
            objects_data.append(shape_data)
            if version == "v2":
                shape_xml = (
                    f"<mxCell id=\"{shape['id']}-33\" "
                    f"value=\"{escape(shape['solution'])}&lt;br&gt;&lt;"
                    f"span style=&quot;font-size: 3px&quot;&gt;"
                    f"{shape['group_of_data']}&lt;/span&gt;\" "
                    f"style=\"html=1;outlineConnect=0;whiteSpace=wrap;verticalAlign=middle;"
                    f"fontSize=3.6;fontStyle=0;fontFamily=Helvetica;fillColor=#fafdffff;"
                    f"strokeColor=#dfe1e6;align=center;shape=ext;rounded=1;arcSize=19;\" "
                    f"parent=\"default_layer\" vertex=\"1\" "
                    f"title=\"{escape(shape['solution'])}\">"
                    f"<mxGeometry x=\"{shape['mid_x'] - 28.0 / 2}\" "
                    f"y=\"{shape['mid_y'] - 15.0 / 2}\" "
                    f"width=\"28.0\" height=\"15.0\" as=\"geometry\"/></mxCell>"
                )
                shape_data = createShapeDataAction(
                    request_id=request_id,
                    reference_uuid=diagram_uuid,
                    shape_xml=shape_xml,
                    model_uuid=model_uuid,
                    index=shape['index'] + 100,
                    object_uuid=shape['solution_uuid']
                )
                objects_data.append(shape_data)
        elif shape['shape_type'] == 'newedge':
            if shape['direction'] == 'target':
                shape_xml = (f'<mxCell id="{shape['id']}" style="rounded=0;endArrow=classic;'
                             f'dashed=1;dashPattern=25 25;endSize=2.5;startSize=0;html=1;'
                             f'strokeWidth={shape['width']};'
                             f'strokeColor={shape['color']}" parent="default_layer" edge="1"><mxGeometry '
                             f'width="50" height="50" relative="1" as="geometry">'
                             f'<mxPoint x="{shape['x1']}" y="{shape['y1']}" as="sourcePoint"/>'
                             f'<mxPoint x="{shape['x2']}" y="{shape['y2']}" as="targetPoint"/><Array '
                             f'as="points">'
                             f'<mxPoint x="{shape['mid_x'] if shape['mid_x'] != "" else shape['x2']}" '
                             f'y="{shape['mid_y'] if shape['mid_y'] != "" else shape['y2']}" '
                             f'/></Array></mxGeometry></mxCell>')
            if shape['direction'] == 'both':
                shape_xml = (f'<mxCell id="{shape['id']}" style="rounded=0;endArrow=classic;'
                             f'startArrow=classic;html=1;startSize=2.5;endSize=2.5;'
                             f'strokeWidth={shape['width']};dashed=1;dashPattern=25 25;strokeColor={shape['color']}" '
                             f'parent="default_layer" edge="1"><mxGeometry width="50" height="50" '
                             f'relative="1" as="geometry"><mxPoint x="{shape['x1']}" '
                             f'y="{shape['y1']}" as="sourcePoint"/><mxPoint x="{shape['x2']}" '
                             f'y="{shape['y2']}" as="targetPoint"/><Array as="points">'
                             f'<mxPoint x="{shape['mid_x'] if shape['mid_x'] != "" else shape['x2']}" '
                             f'y="{shape['mid_y'] if shape['mid_y'] != "" else shape['y2']}" '
                             f'/></Array></mxGeometry></mxCell>')
            if shape['direction'] == 'source':
                shape_xml = (f'<mxCell id="{shape['id']}" style="rounded=0;startArrow=classic;'
                             f'startSize=2.5;endSize=0;html=1;strokeWidth={shape['width']};dashed=1;'
                             f'dashPattern=25 25;strokeColor={shape['color']}" '
                             f'parent="default_layer" edge="1"><mxGeometry width="50" '
                             f'height="50" relative="1" as="geometry"><mxPoint x="{shape['x1']}" '
                             f'y="{shape['y1']}" as="sourcePoint"/>'
                             f'<mxPoint x="{shape['x2']}" y="{shape['y2']}" as="targetPoint"/><Array '
                             f'as="points">'
                             f'<mxPoint x="{shape['mid_x'] if shape['mid_x'] != "" else shape['x2']}" '
                             f'y="{shape['mid_y'] if shape['mid_y'] != "" else shape['y2']}" '
                             f'/></Array></mxGeometry></mxCell>')
            shape_data = createEdgeShapeData(
                request_id=request_id,
                reference_uuid=diagram_uuid,
                shape_xml=shape_xml
            )
            objects_data.append(shape_data)
            if version == "v2":
                shape_xml = (
                    f"<mxCell id=\"{shape['id']}-33\" "
                    f"value=\"{escape(shape['solution'])}&lt;br&gt;&lt;"
                    f"span style=&quot;font-size: 3px&quot;&gt;"
                    f"{shape['group_of_data']}&lt;/span&gt;\" "
                    f"style=\"html=1;outlineConnect=0;whiteSpace=wrap;verticalAlign=middle;"
                    f"fontSize=3.6;fontStyle=0;fontFamily=Helvetica;fillColor=#fafdffff;"
                    f"strokeColor=#dfe1e6;align=center;shape=ext;rounded=1;arcSize=19;\" "
                    f"parent=\"default_layer\" vertex=\"1\" "
                    f"title=\"{escape(shape['solution'])}\">"
                    f"<mxGeometry x=\"{shape['mid_x'] - 28.0 / 2}\" "
                    f"y=\"{shape['mid_y'] - 15.0 / 2}\" "
                    f"width=\"28.0\" height=\"15.0\" as=\"geometry\"/></mxCell>"
                )
                shape_data = createShapeDataAction(
                    request_id=request_id,
                    reference_uuid=diagram_uuid,
                    shape_xml=shape_xml,
                    model_uuid=model_uuid,
                    index=shape['index'] + 100,
                    object_uuid=shape['solution_uuid']
                )
                objects_data.append(shape_data)
        else:
            shape_style = {
                "node": "html=1;outlineConnect=0;whiteSpace=wrap;verticalAlign=middle;fontSize=4.2;fontStyle=1;"
                        "fontFamily=Helvetica;fillColor=#f2f4faff;strokeColor=#dfe1e6ff;align=center;"
                        "shape=ext;rounded=1;arcSize=25;strokeWidth=0.7;",
                "mainnode": "html=1;outlineConnect=0;whiteSpace=wrap;verticalAlign=middle;"
                            "fontSize=4.2;fontStyle=1;fontFamily=Helvetica;fillColor=#f2f4faff;"
                            "strokeColor=#0049ffff;align=center;shape=ext;rounded=1;arcSize=25;strokeWidth=1;",
                "newnode": "html=1;outlineConnect=0;whiteSpace=wrap;verticalAlign=middle;"
                           "fontSize=4.2;fontStyle=1;fontFamily=Helvetica;fillColor=#d4efa0ff;"
                           "strokeColor=#dfe1e6ff;align=center;shape=ext;rounded=1;arcSize=25;strokeWidth=0.7;",
                "changingnode": "html=1;outlineConnect=0;whiteSpace=wrap;verticalAlign=middle;"
                                "fontSize=4.2;fontStyle=1;fontFamily=Helvetica;fillColor=#f9d4acff;"
                                "strokeColor=#dfe1e6ff;align=center;shape=ext;rounded=1;arcSize=25;strokeWidth=0.7;"
            }.get(shape['shape_type'])
            # print("shape['shape_type']: ", shape['shape_type'])
            shape_xml = (f'<mxCell id="{shape['id']}" value="{escape(shape['name'])}" style="{shape_style}" '
                         f'parent="default_layer" vertex="1" title="{escape(shape['shape_type']).capitalize()}">'
                         f'<mxGeometry x="{shape['x']}" y="{shape['y']}" width="{shape['width']}" '
                         f'height="{shape['height']}" as="geometry"/></mxCell>')
            # Shape data generation
            if (shape['shape_type'] == "node" or shape['shape_type'] == "newnode"
                    or shape['shape_type'] == "changingnode"):
                shape_data = createShapeDataAction(
                    request_id=request_id,
                    reference_uuid=diagram_uuid,
                    shape_xml=shape_xml,
                    model_uuid=model_uuid,
                    index=shape['index'],
                    object_uuid=shape['uuid']
                )
            if shape['shape_type'] == "mainnode":
                shape_data = createShapeData(
                    request_id=request_id,
                    reference_uuid=diagram_uuid,
                    shape_xml=shape_xml,
                    text=shape['name'],
                    model_uuid=model_uuid,
                    index=shape['index'],
                    object_uuid=shape['uuid']
                )
            objects_data.append(shape_data)
    payload = {
        "data": objects_data
    }
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "add_shapes",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        # print("response_data: ", response_data)
        if 'uuids' in response_data and len(response_data['uuids']) > 0:
            logger.info(
                "Shapes added successfully",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "added_count": len(response_data['uuids'])
                }
            )
            return None
        else:
            logger.error(
                "Failed to add shapes",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "response": response.text[:500]
                }
            )
            return None

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


def createShapeDataAction(
        request_id: str,
        reference_uuid: str,
        shape_xml: str,
        model_uuid: str,
        index: int,
        object_uuid: str
):
    """Создание данных фигуры с взаимодействиями"""
    func_name = "createShapeDataAction"

    logger.debug(
        "Starting shape data with actions creation",
        extra={
            "request_id": request_id,
            "function": func_name,
            "object_uuid": object_uuid
        }
    )

    try:
        required_params = {
            "reference_uuid": reference_uuid,
            "shape_xml": shape_xml,
            "model_uuid": model_uuid,
            "object_uuid": object_uuid,
        }

        missing_params = [k for k, v in required_params.items() if not v]
        if missing_params:
            error_msg = f"Missing parameters: {', '.join(missing_params)}"
            logger.error(
                "Validation failed",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "missing_params": missing_params
                }
            )
            raise ValueError(error_msg)

        shape_data = {
            "uuid": None,
            "diagramUuid": reference_uuid,
            "name": "1",
            "isTemplate": False,
            "reference": {
                "classUuid": None,
                "type": "objects",
                "entityDeleted": False,
                "modelUuid": model_uuid,
                "indicatorUuid": None,
                "datasetUuid": None,
                "uuid": object_uuid,
            },
            "actions": [{
                "action": "double_click",
                "command": "transferEntity",
                "entities": [],
                "global": False,
                "orderIndex": 0,
                "settings": {
                    "alternateEntity": {},
                    "tags": [{
                        "tag": "2клик"
                    }]
                }
            }, {
                "action": "hover",
                "command": "highlightShape",
                "entities": [],
                "global": False,
                "orderIndex": 0,
                "settings": {
                    "borderColor": "#015fffff",
                    "borderSize": "0.5",
                    "fillColor": "#ffffff00",
                    "useBorderColor": True,
                    "useBorderSize": True,
                    "useFillColor": True,
                    "arcSize": 25,
                    "shape": "ext",
                    "rounded": 1
                }
            }],
            "properties": {
                "index": index,
                "entitiesSettings": {},
                "createDate": "",
                "xml": shape_xml,
                "conditions": [],
                "expressions": [],
                "viewStates": []
            }
        }

        logger.debug(
            "Shape data created successfully",
            extra={
                "request_id": request_id,
                "function": func_name,
            }
        )
        return shape_data

    except ValueError as e:
        logger.error(
            "Validation error",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "params": required_params
            }
        )
        raise
    except Exception as e:
        logger.error(
            "Error creating shape data",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        raise


def createShapeData(
        request_id: str,
        reference_uuid: str,
        shape_xml: str,
        text: str,
        model_uuid: str,
        index: int,
        object_uuid: str
):
    """Создание данных фигуры"""
    func_name = "createShapeData"

    logger.debug(
        "Starting shape data creation",
        extra={
            "request_id": request_id,
            "function": func_name,
            "object_uuid": object_uuid
        }
    )

    try:
        required_params = {
            "reference_uuid": reference_uuid,
            "shape_xml": shape_xml,
            "model_uuid": model_uuid,
            "object_uuid": object_uuid,
        }

        missing_params = [k for k, v in required_params.items() if not v]
        if missing_params:
            error_msg = f"Missing parameters: {', '.join(missing_params)}"
            logger.error(
                "Validation failed",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "missing_params": missing_params
                }
            )
            raise ValueError(error_msg)

        shape_data = {
            "uuid": None,
            "diagramUuid": reference_uuid,
            "name": text,
            "isTemplate": False,
            "reference": {
                "classUuid": None,
                "type": "objects",
                "entityDeleted": False,
                "modelUuid": model_uuid,
                "indicatorUuid": None,
                "datasetUuid": None,
                "uuid": object_uuid,
            },
            "properties": {
                "index": index,
                "entitiesSettings": {},
                "createDate": "",
                "xml": shape_xml,
                "conditions": [],
                "expressions": [],
                "viewStates": []
            }
        }

        logger.debug(
            "Shape data created successfully",
            extra={
                "request_id": request_id,
                "function": func_name,
            }
        )
        return shape_data

    except ValueError as e:
        logger.error(
            "Validation error",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "params": required_params
            }
        )
        raise
    except Exception as e:
        logger.error(
            "Error creating shape data",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        raise


def createEdgeShapeData(
        request_id: str,
        reference_uuid: str,
        shape_xml: str
):
    """Создание данных фигуры-линии"""
    func_name = "createEdgeShapeData"

    logger.debug(
        "Starting edge shape data creation",
        extra={
            "request_id": request_id,
            "function": func_name,
            "reference_uuid": reference_uuid
        }
    )

    try:
        required_params = {
            "reference_uuid": reference_uuid,
            "shape_xml": shape_xml
        }

        missing_params = [k for k, v in required_params.items() if not v]
        if missing_params:
            error_msg = f"Missing parameters: {', '.join(missing_params)}"
            logger.error(
                "Validation failed",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "missing_params": missing_params
                }
            )
            raise ValueError(error_msg)

        shape_data = {
            "uuid": None,
            "diagramUuid": reference_uuid,
            "isTemplate": False,
            "properties":
                {
                    "xml": shape_xml,
                    "index": 0,
                    "lineEdgePositioning": True,
                    "viewStats": []
                },
            "reference":
                {
                    "classUuid": None,
                    "datasetUuid": None,
                    "modelUuid": None,
                    "objectUuid": None,
                    "indicatorUuid": None,
                    "type": "undefined",
                    "uuid": None,
                },
            "actions": []
        }

        logger.debug(
            "Edge shape data created successfully",
            extra={
                "request_id": request_id,
                "function": func_name,
            }
        )
        return shape_data

    except ValueError as e:
        logger.error(
            "Validation error",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "params": required_params
            }
        )
        raise
    except Exception as e:
        logger.error(
            "Error creating edge shape data",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        raise


def createGraph(
        data: List[Dict[str, Any]],
        version: str,
        diagram_filter: str,
        request_id: str
):
    logging.info("Starting graph creation process...")
    logging.info(f"Received data count: {len(data)}")
    logging.info(f"Graph version: {version}")
    logging.info(f"Applied filter: {diagram_filter}")
    # Разделяем строку по символу '|' и дополняем до 4 элементов пустыми строками
    parts = diagram_filter.split('|')
    parts = (parts + [''] * 4)[:4]

    # Обрабатываем поля фильтра
    system_filter = parts[0].strip() if parts[0].strip() else ""
    intpat_filter = parts[1].strip() if parts[1].strip() else ""
    # В строке фильтра пока берется 4 часть, так как строка на вход не исправлена для требований мвп2
    deldata_filter = parts[3].strip()

    try:
        deldata_filter = bool(int(deldata_filter)) if deldata_filter in ("0", "1") else ""
    except ValueError:
        deldata_filter = ""
        logging.warning("Invalid deldata filter value, using default")

    logging.info(f"System filter: {system_filter}")
    logging.info(f"Integration pattern filter: {intpat_filter}")
    logging.info(f"Deleted data filter: {deldata_filter}")

    # Преобразуем в множества для проверки вхождения
    system_filters = set([x.strip() for x in system_filter.split(',')]) if system_filter else set()
    intpat_filters = set([x.strip() for x in intpat_filter.split(',')]) if intpat_filter else set()
    filtered_data = []

    for idx, item in enumerate(data):
        try:
            # Проверка обязательных полей
            if not all(key in item for key in ['relatedSourceName', 'relatedDestinationName',
                                               'integrationPattern', 'deletedData']):
                logging.error(f"Item {idx} missing required fields: {item}")
                continue

            # Применение фильтров
            system_match = (
                    item.get('relatedSourceName', '').strip() in system_filters or
                    item.get('relatedDestinationName', '').strip() in system_filters
            ) if system_filters else True

            intpat_match = (
                    item.get('integrationPattern', '').strip() in intpat_filters
            ) if intpat_filters else True

            deldata_match = (
                    item.get('deletedData', False) == deldata_filter
            ) if deldata_filter != "" else True

            if system_match and intpat_match and deldata_match:
                filtered_data.append(item)

        except Exception as e:
            logging.error(f"Error processing item {idx}: {str(e)}")
            continue

    logging.info(f"Items after filtering: {len(filtered_data)}")

    if not filtered_data:
        logging.error("No data available after filtering. Check filter settings.")
        return None, None

    try:
        # Создание графа
        G = nx.MultiGraph()

        node_status: Dict[str, Dict[str, Any]] = {}

        required_keys = {
            'v1': ['relatedSourceUuid', 'relatedDestinationUuid', 'integrationSolution'],
            'v2': ['relatedSourceUuid', 'relatedDestinationUuid', 'integrationSolution',
                   'integrationUuid', 'groupOfData', 'groupUuid']
        }[version]

        # print("filtered_data: ", filtered_data)

        added_edges = 0
        for idx, item in enumerate(filtered_data):
            missing_keys = [key for key in required_keys if key not in item]
            if missing_keys:
                logging.warning(f"Skipping item {idx} due to missing keys: {missing_keys}")
                continue

            try:
                source = item['relatedSourceUuid']
                destination = item['relatedDestinationUuid']
                solution = escape(item['integrationSolution'])
                is_request = item.get('identifierRequest', False)
                request_type = item.get('identifierRequestType', "")

                # --- Собирать параметры узлов, не создавая граф ещё ---
                for node in (source, destination):
                    prev = node_status.get(node, {"isRequest": False, "request_type": ""})
                    # once True — always True
                    prev["isRequest"] = prev["isRequest"] or is_request
                    # request_type priority: Новая > Изменяется > ""
                    if "Новая" in (prev["request_type"], request_type):
                        prev["request_type"] = "Новая"
                    elif "Изменяется" in (prev["request_type"], request_type):
                        prev["request_type"] = "Изменяется"
                    else:
                        # сохраняем первое непустое
                        prev["request_type"] = prev["request_type"] or request_type
                    node_status[node] = prev

                if version == "v2":
                    solutionUuid = item['integrationUuid']
                    groupOfData = escape(item['groupOfData'])
                    groupOfDataUuid = item['groupUuid']
                    G.add_edge(source, destination,
                               solution=solution, solutionUuid=solutionUuid,
                               groupOfData=groupOfData, groupOfDataUuid=groupOfDataUuid,
                               orig_source=source, isRequest=is_request, request_type=request_type)
                else:
                    G.add_edge(source, destination, solution=solution, orig_source=source,
                               isRequest=is_request, request_type=request_type)
                    # print("source:", source)
                    # print("destination:", destination)
                    # print("item.get('identifierRequest', False):", item.get('identifierRequest', False))

                added_edges += 1

            except KeyError as e:
                logging.error(f"Missing key in item {idx}: {str(e)}")
                continue
            except Exception as e:
                logging.error(f"Error adding edge for item {idx}: {str(e)}")
                continue

        logging.info(f"Graph created with {len(G.nodes)} nodes and {added_edges} edges")

        # Расставляем атрибуты на узлах по итогам всех заявок
        for node, attrs in node_status.items():
            G.add_node(node, **attrs)
            logging.info(f"Applied final node statuses: {len(node_status)} nodes")

        if len(G.nodes) == 0 or added_edges == 0:
            logging.error("Empty graph structure created. Check data validity.")
            return None, None

        return G, filtered_data

    except Exception as e:
        logging.error(f"Critical error in graph creation: {str(e)}, request_id: {request_id}")
        logging.error(traceback.format_exc())
        return None


def adjustNodePosition(node, pos, G, min_distance, min_angle_deg):
    neighbors = list(G.neighbors(node))
    if len(neighbors) < 2:
        return pos

    vectors = []
    for n in neighbors:
        dx = pos[n][0] - pos[node][0]
        dy = pos[n][1] - pos[node][1]
        vectors.append((dx, dy))

    # Проверка всех комбинаций векторов
    for (dx1, dy1), (dx2, dy2) in itertools.combinations(vectors, 2):
        angle = math.degrees(math.atan2(dy2, dx2) - math.atan2(dy1, dx1))
        angle_diff = abs(angle % 180)

        if angle_diff < min_angle_deg:
            # Усиленное смещение
            perp_dx = -dy1 * 1.5  # Увеличенный коэффициент
            perp_dy = dx1 * 1.5
            norm = math.hypot(perp_dx, perp_dy) or 1e-5

            pos[node] = (
                pos[node][0] - (perp_dx / norm) * min_distance * 3,
                pos[node][1] - (perp_dy / norm) * min_distance * 3
            )
            break
    return pos


def scalePositions(G, center_x, center_y, min_distance, object_width, object_height,
                   scale_factor_amp, min_angle, max_iter):
    object_width += 20
    object_height += 20

    total_width_required = (min_distance + object_width) * len(G)
    total_height_required = (min_distance + object_height) * len(G)

    # Заданные границы
    X_MIN, Y_MIN = 40, 40
    X_MAX, Y_MAX = 4680, 3300

    if total_width_required > (X_MAX - X_MIN) or total_height_required > (Y_MAX - Y_MIN):
        logging.warning(
            f"No room for graph! Needed: {total_width_required}x{total_height_required} "
            f"available: {X_MAX - X_MIN}x{Y_MAX - Y_MIN}"
        )

    # Если граф имеет 2 узла - задать фиксированное расстояние
    if len(G.nodes) == 2:
        node1, node2 = list(G.nodes)
        return {
            node1: (center_x - object_width, center_y),
            node2: (center_x + object_width, center_y)
        }

    # Обработка изолированных узлов
    connected_components = list(nx.connected_components(G))
    if not connected_components:
        return {}
    # Находим основную компоненту (наибольшую)
    main_component = max(connected_components, key=len)
    # Все остальные компоненты считаем изолированными
    isolated_components = [comp for comp in connected_components if comp != main_component]
    isolated_nodes = [node for comp in isolated_components for node in comp]
    # print(f"[DEBUG] Изолированные узлы: {isolated_nodes}")
    main_graph = G.copy()
    main_graph.remove_nodes_from(isolated_nodes)

    # Раскладка основного графа
    pos_main = nx.kamada_kawai_layout(main_graph) if main_graph.nodes else {}

    # Масштабируем координаты для обеспечения минимального расстояния
    all_x = [x for x, y in pos_main.values()]
    all_y = [y for x, y in pos_main.values()]

    min_x, max_x = min(all_x), max(all_x)
    min_y, max_y = min(all_y), max(all_y)

    current_width = max_x - min_x
    current_height = max_y - min_y

    # Рассчитываем требуемый масштаб
    req_width = (min_distance + object_width) * (len(main_graph) - 1)
    req_height = (min_distance + object_height) * (len(main_graph) - 1)

    scale_x = req_width / current_width if current_width != 0 else 1
    scale_y = req_height / current_height if current_height != 0 else 1
    scale_factor = (scale_x + scale_y) * scale_factor_amp

    # Применяем масштабирование и округление
    for node in pos_main:
        x, y = pos_main[node]
        pos_main[node] = (
            float(x * scale_factor * 2),
            float(y * scale_factor)
        )

    # Параметры сетки для изолированных компонент
    grid_params = {
        'padding_x': object_width * 1.5,  # Горизонтальный отступ
        'padding_y': object_height * 1.5,  # Вертикальный отступ
        'max_cols': 2  # Максимум колонок в сетке
    }

    # Позиционирование изолированных компонент
    pos_isolated = {}

    if pos_main:
        min_y_main = min(y for _, y in pos_main.values())
        min_x_main = min(x for _, x in pos_main.values())
        y_bottom = min_y_main - 200
        x_bottom = min_x_main - 200
    else:
        y_bottom = center_y - 200
        x_bottom = center_y - 200

    for i, comp in enumerate(isolated_components):
        # Создаем подграф для компоненты
        subgraph = G.subgraph(comp)

        # Рассчитываем размеры сетки
        num_nodes = len(comp)
        cols = min(num_nodes, grid_params['max_cols'])
        rows = math.ceil(num_nodes / cols)

        # Базовые координаты для компоненты
        base_x = x_bottom + (cols * grid_params['padding_x'] + 300)
        base_y = y_bottom - i * (rows * grid_params['padding_y'])

        # Распределение узлов в сетке
        for idx, node in enumerate(subgraph.nodes()):
            row = idx // cols
            col = idx % cols
            pos_isolated[node] = (
                base_x + col * grid_params['padding_x'],
                base_y - row * grid_params['padding_y']
            )

        # Объединяем позиции
    pos = {**pos_main, **pos_isolated}

    # Центрирование
    all_x = [x for x, y in pos.values()]
    all_y = [y for x, y in pos.values()]
    current_center_x = sum(all_x) / len(pos)
    current_center_y = sum(all_y) / len(pos)
    dx, dy = center_x - current_center_x, center_y - current_center_y
    for node in pos:
        pos[node] = (int(pos[node][0] + dx), int(pos[node][1] + dy))

    # Итеративная коррекция углов, расстояний и пересечений
    for _ in range(max_iter):
        nodes = list(pos.items())
        moved = False

        # Коррекция углов
        for node in main_graph.nodes():
            pos = adjustNodePosition(node, pos, main_graph, min_distance, min_angle)

        # Проверка расстояний между всеми узлами
        for i, (n1, (x1, y1)) in enumerate(nodes):
            for j, (n2, (x2, y2)) in enumerate(nodes[i + 1:], i + 1):
                dx = x2 - x1
                dy = y2 - y1
                distance = math.hypot(dx, dy)

                while distance < min_distance:
                    # Смещение обоих узлов для равномерного отдаления
                    shift = (min_distance - distance) * 2
                    norm = math.hypot(dx, dy) if math.hypot(dx, dy) != 0 else 1e-5
                    dir_x = dx / norm
                    dir_y = dy / norm

                    pos[n1] = (x1 - dir_x * shift, y1 - dir_y * shift)
                    pos[n2] = (x2 + dir_x * shift, y2 + dir_y * shift)
                    moved = True
                    dx = x2 - x1
                    dy = y2 - y1
                    distance = math.hypot(dx, dy)

        if not moved:
            break

    # Финальная проверка всех пар
    nodes = list(pos.items())
    for i, (n1, (x1, y1)) in enumerate(nodes):
        for j, (n2, (x2, y2)) in enumerate(nodes[i + 1:], i + 1):
            dx = x2 - x1
            dy = y2 - y1
            distance = math.hypot(dx, dy)

            while distance < min_distance:
                shift = (min_distance - distance) * 2
                norm = math.hypot(dx, dy) if math.hypot(dx, dy) != 0 else 1e-5
                dir_x = dx / norm
                dir_y = dy / norm

                pos[n1] = (x1 - dir_x * shift, y1 - dir_y * shift)
                pos[n2] = (x2 + dir_x * shift, y2 + dir_y * shift)
                dx = x2 - x1
                dy = y2 - y1
                distance = math.hypot(dx, dy)

    # Функция для нормализации координат
    def clamp_coordinates(pos):
        x = max(X_MIN, min(pos[0], X_MAX - object_width))
        y = max(Y_MIN, min(pos[1], Y_MAX - object_height))
        return (x, y)

    # Применяем ограничения ко всем позициям
    for node in pos:
        pos[node] = clamp_coordinates(pos[node])

    # Дополнительная проверка на минимальное расстояние
    nodes = list(pos.items())
    for i in range(len(nodes)):
        for j in range(i + 1, len(nodes)):
            n1, (x1, y1) = nodes[i]
            n2, (x2, y2) = nodes[j]
            dx = x2 - x1
            dy = y2 - y1
            distance = math.hypot(dx, dy)

            # Если узлы слишком близко - раздвигаем к границам
            while distance < min_distance:
                shift = (min_distance - distance) * 1.2
                dir_x = dx / distance if distance != 0 else 0
                dir_y = dy / distance if distance != 0 else 0

                new_x1 = max(X_MIN, x1 - dir_x * shift)
                new_y1 = max(Y_MIN, y1 - dir_y * shift)
                new_x2 = min(X_MAX, x2 + dir_x * shift)
                new_y2 = min(Y_MAX, y2 + dir_y * shift)

                # Обновляем позиции
                pos[n1] = (new_x1, new_y1)
                pos[n2] = (new_x2, new_y2)

                # Пересчитываем дистанцию
                dx = new_x2 - new_x1
                dy = new_y2 - new_y1
                distance = math.hypot(dx, dy)

    return pos


def calculateEdgeThickness(G, version):
    # Собираем данные по всем рёбрам
    edge_counts = defaultdict(lambda: defaultdict(int))
    # Дополнительная мапа для направления потоков
    direction_map = defaultdict(str)
    direction_data = defaultdict(lambda: {'forward': 0, 'backward': 0})
    for u, v, data in G.edges(data=True):
        solution = data.get('solution')
        orig_source = data.get('orig_source')
        isRequest = data.get('isRequest', False)
        request_type = data.get('request_type', "")

        # Формируем ключ в зависимости от версии
        if version == "v2":
            solution_uuid = data.get('solutionUuid', '')
            group_of_data = data.get('groupOfData', 'default')
            group_of_data_uuid = data.get('groupOfDataUuid', '')
            key = (u, v, solution, solution_uuid, group_of_data, group_of_data_uuid, isRequest, request_type)
        else:
            key = (u, v, solution, isRequest, request_type)

        # Определяем направление для данного ребра.
        # Пусть min(u,v) считается за "target" направление, а если orig_source не равен min(u,v) – то "source".
        if orig_source == u:  # Исходное направление u -> v
            direction_data[key]['forward'] += 1
        else:  # Обратное направление v -> u
            direction_data[key]['backward'] += 1

        edge_counts[key][solution] += 1

    # Собираем все значения потоков
    all_counts = []
    for solution_counts in edge_counts.values():
        all_counts.extend(solution_counts.values())
    if not all_counts:
        # return {}, {}
        return {}
    # Определяем глобальные минимум и максимум
    global_min = min(all_counts) if all_counts else 0
    global_max = max(all_counts) if all_counts else 1
    delta = global_max - global_min

    thickness_map = {}
    # Теперь формируем мапу направления для каждого ребра
    for key, solution_counts in edge_counts.items():
        for solution_type, count in solution_counts.items():
            if delta == 0:
                # Все значения равны
                thickness = 0.1
            else:
                # Линейная интерполяция между 1 и 5
                thickness = 0.1 + (count - global_min) / delta * 0.4
            # Ограничение и округление
            thickness = max(0.1, min(thickness, 0.5))
            # Store the thickness with a key that includes all relevant metadata
            thickness_map[key] = round(thickness, 2)
        # Определяем итоговое направление
        fwd = direction_data[key]['forward']
        bwd = direction_data[key]['backward']
        if fwd > 0 and bwd > 0:
            direction_map[key] = 'both'
        elif fwd > 0:
            direction_map[key] = 'target'  # Стрелка к v
        else:
            direction_map[key] = 'source'  # Стрелка к u
    # print("direction_map:", direction_map)
    return thickness_map, direction_map


def generateShapesData(G, scaled_pos, nodes_names, thickness_map, direction_map, color_map, object_width,
                       object_height, index, version, filtered_data,
                       class_flow_union_object_uuid, model_uuid, parent_folder_flow_uuid,
                       class_link_flow_uuid, project_uuid, token, object_uuid=None, request_id=None):
    shapes_data = []
    node_id_map = {}  # To map node UUIDs to generated IDs
    # Create dictionary for O(1) lookups
    name_map = {n['uuid']: escape(n['name']) for n in nodes_names}
    # print("name_map:", name_map)
    is_request_map = {
        node: G.nodes[node].get('isRequest', False)
        for node in G.nodes()
    }
    request_type_map = {
        node: G.nodes[node].get('request_type', "")
        for node in G.nodes()
    }
    # print("Debug is_request_map: ", is_request_map)

    # Если версия v2 и передан nodes_names_v2, фильтруем узлы графа
    if version == "v2" and nodes_names is not None:
        # Создаём список UUID из nodes_names_v2
        nodes_names_uuids = [n['uuid'] for n in nodes_names]
        # Фильтруем узлы графа, оставляя только те, которые есть в nodes_names_v2
        nodes_to_keep = [node for node in G.nodes() if node in nodes_names_uuids]
        # Создаём подграф только с нужными узлами
        G = G.subgraph(nodes_to_keep).copy()

        if object_uuid is not None:
            # Для MultiGraph собираем рёбра с ключами
            edges_to_keep = []
            for u, v, key in G.edges(keys=True):
                if u == object_uuid or v == object_uuid:
                    edges_to_keep.append((u, v, key))
            G = G.edge_subgraph(edges_to_keep).copy()

    # print("G.nodes():", G.nodes())

    # Generate shapes data for nodes
    for node in G.nodes():
        # Определяем shape_type на основе isRequest
        is_request = is_request_map.get(node)
        request_type = request_type_map.get(node)
        if is_request is True:
            if request_type == "Новая":
                shape_type = "newnode"
            if request_type == "Изменяется":
                shape_type = "changingnode"
        else:
            shape_type = "node"
        x, y = scaled_pos[node]
        x_centered = x - object_width / 2
        y_centered = y - object_height / 2
        node_name = name_map.get(node, 'Unknown')
        node_id = str(uuid.uuid4())
        node_id_map[node] = node_id
        # Переопределение для v2 и object_uuid
        if version == "v2" and node == object_uuid:
            shape_type = "mainnode"
        # print("node uuid: ", node)
        shapes_data.append({
            'shape_type': shape_type,
            'uuid': node,
            'name': escape(node_name),
            'x': x_centered,
            'y': y_centered,
            'width': object_width,
            'height': object_height,
            'index': index + 100,
            'id': node_id
        })
        index += 1

    # print("shapes_data for nodes finished: ", shapes_data)
    # Generate shapes data for edges
    shapes_data = addEdgesToShapesData(G, scaled_pos, thickness_map, direction_map, shapes_data, index,
                                       node_id_map, color_map, object_width, object_height, name_map, version,
                                       filtered_data, class_flow_union_object_uuid, model_uuid,
                                       parent_folder_flow_uuid, class_link_flow_uuid, project_uuid, token, request_id)
    return shapes_data


# Функция для нахождения точки пересечения линии с прямоугольником
def getEdgePoint(x1, y1, x2, y2, obj_width, obj_height, offset_along=0):
    dx = x2 - x1
    dy = y2 - y1
    half_width = obj_width / 2
    half_height = obj_height / 2

    # Находим точку пересечения с прямоугольником
    if dx == 0:
        intersect = (x1, y1 + half_height * (1 if dy > 0 else -1))
    elif dy == 0:
        intersect = (x1 + half_width * (1 if dx > 0 else -1), y1)
    else:
        tx = (half_width if dx > 0 else -half_width) / dx
        ty = (half_height if dy > 0 else -half_height) / dy
        t = min(tx, ty)
        intersect = (x1 + dx * t, y1 + dy * t)

    # Смещение вдоль линии с учётом направления
    length = math.hypot(dx, dy)
    if length > 0:
        unit_dx = dx / length
        unit_dy = dy / length
        intersect = (
            intersect[0] + unit_dx * offset_along,
            intersect[1] + unit_dy * offset_along
        )
    return intersect


def addEdgesToShapesData(G, scaled_pos, thickness_map, direction_map, shapes_data, index, node_id_map, color_map,
                         object_width, object_height, name_map, version, filtered_data,
                         class_flow_union_object_uuid, model_uuid, parent_folder_flow_uuid,
                         class_link_flow_uuid, project_uuid, token, request_id=None):
    # Словарь для хранения смещений рёбер
    edge_offset = defaultdict(float)
    # Словарь для группировки рёбер по типу solution
    grouped_edges = defaultdict(list)

    # Проверяем, что scaled_pos содержит все узлы
    if not all(node in scaled_pos for node in G.nodes):
        raise ValueError("scaled_pos does not contain coordinates for all nodes in the graph.")

    # Группируем рёбра по парам узлов и типу solution
    for u, v, data in G.edges(data=True):
        solution = data.get('solution', 'default')  # Используем значение по умолчанию
        isRequest = data.get('isRequest', False)
        request_type = data.get('request_type', "")
        if version == "v2":
            solution_uuid = data.get('solutionUuid', '')
            group_of_data = data.get('groupOfData', 'default')
            group_of_data_uuid = data.get('groupOfDataUuid', '')
            key = (u, v, solution, solution_uuid, group_of_data, group_of_data_uuid, isRequest,
                   request_type)
        else:
            key = (u, v, solution, isRequest, request_type)
        grouped_edges[key].append((u, v, data))

    # Проходим по сгруппированным рёбрам
    for key, edges in grouped_edges.items():
        if version == "v2":
            if len(key) == 8:  # Проверяем, что ключ содержит 8 значений
                u, v, solution, solution_uuid, group_of_data, group_of_data_uuid, isRequest, request_type = key
                thickness = thickness_map.get(key, 0.1)  # Получаем толщину из thickness_map
            else:
                raise ValueError(f"Invalid key format for v2: {key}")
        else:
            if len(key) == 5:  # Проверяем, что ключ содержит 5 значения
                u, v, solution, isRequest, request_type = key
                thickness = thickness_map.get(key, 0.1)  # Получаем толщину из thickness_map
            else:
                raise ValueError(f"Invalid key format for v1: {key}")

        # Получаем координаты узлов
        try:
            x1_centered, y1_centered = scaled_pos[u]
            x2_centered, y2_centered = scaled_pos[v]
        except KeyError as e:
            raise ValueError(f"Node {e} not found in scaled_pos.")

        # Находим точки пересечения с прямоугольниками
        x1, y1 = getEdgePoint(x1_centered, y1_centered, x2_centered, y2_centered, object_width, object_height)
        x2, y2 = getEdgePoint(x2_centered, y2_centered, x1_centered, y1_centered, object_width, object_height)
        # Получаем цвет ребра из color_map
        color = color_map.get(solution, 'black')  # Цвет по умолчанию
        # Генерируем уникальный идентификатор ребра
        edge_id = str(uuid.uuid4())

        # Логика смещения для v2
        if version == "v2":
            current_offset = edge_offset.get((u, v), 0)
            angle = math.atan2(y2_centered - y1_centered, x2_centered - x1_centered)
            perp_angle = angle + math.pi / 2  # Перпендикулярный угол

            # Перпендикулярное смещение для параллельных рёбер
            if current_offset == 1:
                perp_offset = (2 // 2) * 3
            else:
                perp_offset = (current_offset // 2) * 2  # Расстояние между рёбрами
            direction_offset = (-1) ** current_offset  # Чередуем направление
            x_perp = direction_offset * perp_offset * math.cos(perp_angle)
            y_perp = direction_offset * perp_offset * math.sin(perp_angle)
            # Применяем смещения
            x1_centered_offset = x1_centered + x_perp
            y1_centered_offset = y1_centered + y_perp
            x2_centered_offset = x2_centered + x_perp
            y2_centered_offset = y2_centered + y_perp

            # Получаем точки с двойным смещением
            x1, y1 = getEdgePoint(
                x1_centered_offset, y1_centered_offset,
                x2_centered_offset, y2_centered_offset,
                object_width, object_height
                # offset_along=-along_offset  # Смещение ОТ границы
            )
            x2, y2 = getEdgePoint(
                x2_centered_offset, y2_centered_offset,
                x1_centered_offset, y1_centered_offset,
                object_width, object_height
                # offset_along=along_offset  # Смещение К границе
            )

            mx = (x1 + x2) / 2
            my = (y1 + y2) / 2
            angle = math.atan2(y2 - y1, x2 - x1)
            perp_angle = angle + math.pi / 2

            if current_offset == 2:
                offset = 1 * 30
            else:
                offset = current_offset * 30
            dx = offset * direction_offset * math.cos(perp_angle)
            dy = offset * direction_offset * math.sin(perp_angle)
            edge_offset[(u, v)] = current_offset + 1
            if current_offset == 0:
                # Смещение вдоль линии к целевому узлу
                shift_factor = 0.05
                mid_x = x1 + (x2 - x1) * (0.5 + shift_factor)
                mid_y = y1 + (y2 - y1) * (0.5 + shift_factor)
            else:
                mid_x = mx + dx
                mid_y = my + dy
            # Расчет позиции для надписи группы
            group_x = x1 + (mid_x - x1) * 0.70
            group_y = y1 + (mid_y - y1) * 0.70
            # print("solution: ", solution)
            # print("mid_x: ", mid_x)
            # print("mid_y: ", mid_y)

            # Создание объекта объединяющего потоки
            name = (name_map.get(u, 'Unknown') + "_" + name_map.get(v, 'Unknown') + "_" + solution + "_" +
                    group_of_data)
            # print("name: ", name)
            link_uuid_list = []
            for item in filtered_data:
                # Проверяем оба направления связи
                if ((item['relatedSourceUuid'] == u and item['relatedDestinationUuid'] == v) or
                        (item['relatedSourceUuid'] == v and item['relatedDestinationUuid'] == u)):
                    if (item['integrationSolution'] == solution and
                            item['groupOfData'] == group_of_data):
                        link_uuid_list.append({
                            'name': name + "_" + item['name'],
                            'uuid': item['uuid']
                        })
            solution_uuid = createFlowObject(name, class_flow_union_object_uuid, model_uuid, parent_folder_flow_uuid,
                                             class_link_flow_uuid, link_uuid_list, project_uuid, token, request_id)

        else:
            # Логика для v1
            current_offset = edge_offset.get((u, v), 0)
            # Вычисляем угол между узлами
            angle = math.atan2(y2 - y1, x2 - x1)
            perp_angle = angle + math.pi / 2  # Перпендикулярный угол
            offset = current_offset * 1.8
            x_offset = offset * math.cos(perp_angle)
            y_offset = offset * math.sin(perp_angle)
            edge_offset[(u, v)] = current_offset + 1

        # Получаем направление из direction_map
        current_direction = direction_map.get(key, 'target')
        # print("direction: ", current_direction)

        # Добавляем данные о ребре в shapes_data
        shapes_data.append({
            'shape_type': 'edge' if isRequest is False else "newedge",
            'source': node_id_map[u],
            'target': node_id_map[v],
            'color': color,
            'solution': solution,
            'group_of_data': group_of_data if version == "v2" else "",
            'width': "{:.2f}".format(thickness),
            'index': index,
            'id': edge_id,
            'solution_uuid': solution_uuid if version == "v2" else "",
            'group_of_data_uuid': group_of_data_uuid if version == "v2" else "",
            'mid_x': mid_x if version == "v2" else "",
            'mid_y': mid_y if version == "v2" else "",
            'group_x': group_x if version == "v2" else "",
            'group_y': group_y if version == "v2" else "",
            'x1': x1 + x_offset if version == "v1" else x1,
            'y1': y1 + y_offset if version == "v1" else y1,
            'x2': x2 + x_offset if version == "v1" else x2,
            'y2': y2 + y_offset if version == "v1" else y2,
            'direction': current_direction
        })
        index += 1
    # print("shapes_data for edges finished: ", shapes_data)
    return shapes_data


def createFlowObject(
        name: str,
        class_flow_union_object_uuid: str,
        model_uuid: str,
        parent_folder_flow_uuid: str,
        class_link_flow_uuid: str,
        link_uuid_list: List[dict],
        project_uuid: str,
        token: str,
        request_id: str
):
    """Создание объекта объединяющего потоки в папке"""
    func_name = "createFlowObject"
    url = KS_SRV_URL + "/models/create-model-node"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid,
    }

    logger.info(
        "Creating flow object in folder",
        extra={
            "request_id": request_id,
            "function": func_name,
            "folder_uuid": parent_folder_flow_uuid,
            "object_name": name,
            "model_uuid": model_uuid
        }
    )

    payload = {
        "name": name,
        "shortName": "",
        "classUuid": class_flow_union_object_uuid,
        "modelUuid": model_uuid,
        "type": "object",
        "parentUuid": parent_folder_flow_uuid,
        "previousUuid": None,
        "dataTableType": "table",
        "diagramType": 1,
        "localNames": [
            {
                "code": "ru_RU",
                "name": name,
                "short": ""
            }
        ]
    }
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "create_flow_object",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )
        # print("response_data: ", response_data)
        if response_data:
            object_uuid = response_data['referenceUuid']
            logger.info(
                "Flow Object created",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "created_uuid": object_uuid,
                    "duration": round(duration, 3)
                }
            )
            for item in link_uuid_list:
                createFlowLinks(
                    class_link_flow_uuid=class_link_flow_uuid,
                    object_uuid=object_uuid,
                    model_uuid=model_uuid,
                    link_name=item['name'],
                    dest_uuid=item['uuid'],
                    project_uuid=project_uuid,
                    token=token,
                    request_id=request_id
                )
            logger.info(
                "Flow Links created",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "linked_uuid": object_uuid,
                    "duration": round(duration, 3)
                }
            )
            return object_uuid
        else:
            logger.error(
                "Empty UUID in response",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "response": response.text[:200]
                }
            )
            return None

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


def createFlowLinks(
        class_link_flow_uuid: str,
        object_uuid: str,
        model_uuid: str,
        link_name: str,
        dest_uuid: str,
        project_uuid: str,
        token: str,
        request_id: str
):
    """Создание связи"""
    func_name = "createFlowLinks"
    url = KS_SRV_URL + "/objects/create"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid,
    }

    logger.info(
        "Creating flow links",
        extra={
            "request_id": request_id,
            "function": func_name,
            "class_link_flow_uuid": class_link_flow_uuid,
            "link_name": link_name,
            "model_uuid": model_uuid
        }
    )

    payload = {
        "name": link_name,  # "SAP SCM_ArenaData: Eywa_SAP DS_Master data_INT_018",
        "classUuid": class_link_flow_uuid,
        "classesRelationUuid": class_link_flow_uuid,
        "relatedSourceUuid": object_uuid,
        "relatedDestinationUuid": dest_uuid,
        "modelUuids": [
            model_uuid
        ]
    }
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "create_flow_links",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        # print("response_data: ", response_data)
        if not response_data:
            logger.error(
                "Empty UUID in response",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "response": response.text[:200]
                }
            )
            return None
        logger.info(
            "Flow link created",
            extra={
                "request_id": request_id,
                "function": func_name,
                "duration": round(duration, 3)
            }
        )
        return None

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


def clearDiagram(
        diagram_uuid: str,
        project_uuid: str,
        token: str,
        request_id: str
):
    """Очистка диаграммы"""
    func_name = "clearDiagram"
    data = getShapes(project_uuid, diagram_uuid, token, request_id)
    url = KS_SRV_URL + "/shapes/save"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid,
    }

    logger.info(
        "Clearing diagram",
        extra={
            "request_id": request_id,
            "function": func_name,
            "diagram_uuid": diagram_uuid
        }
    )

    payload = {
        "data": None,
        "toDeleteUuids": data
    }
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "clear_diagram",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        # print("response_data: ", response_data)
        if not response_data:
            logger.info(
                "Shapes deleted",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "duration": round(duration, 3)
                }
            )
            return None
        else:
            logger.error(
                "Still data in response",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "response": response.text[:200]
                }
            )
            return None

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


def getShapes(
        project_uuid: str,
        diagram_uuid: str,
        token: str,
        request_id: str
):
    """Получение фигур с диаграммы"""
    func_name = "getShapes"
    url = KS_SRV_URL + "/shapes/get"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid,
    }

    logger.info(
        "Retrieving shapes",
        extra={
            "request_id": request_id,
            "function": func_name,
            "diagram_uuid": diagram_uuid
        }
    )

    payload = {
        "diagramUuid": diagram_uuid
    }
    results = []  # List for data
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "get_shapes",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        # print("response_data: ", response_data)
        shapes = response_data.get('data', {}).get('shapes', [])
        if shapes:
            logger.info(
                "Shapes received",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "duration": round(duration, 3)
                }
            )
            for shape in shapes:
                if shape['properties']['xml'] != '<mxCell id="default_layer" value="Слой" parent="0"/>':
                    results.append(shape['uuid'])
            # print(results)
            return results
        else:
            logger.error(
                "No data in response",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "response": response.text[:200]
                }
            )
            return None

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


def diagramTrigger(
        indicator_graph_trigger_uuid: str,
        object_graph_trigger_uuid: str,
        dataset_graph_trigger_uuid: str,
        project_uuid: str,
        model_uuid: str,
        token: str,
        trigger: int,
        request_id: str
):
    """Триггер диаграммы для модального окна"""
    func_name = "diagramTrigger"
    url = KS_SRV_URL + "/data/save"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid,
    }

    logger.info(
        "Starting to change trigger value",
        extra={
            "request_id": request_id,
            "function": func_name,
            "trigger": trigger,
            "indicator_graph_trigger_uuid": indicator_graph_trigger_uuid,
            "object_graph_trigger_uuid": object_graph_trigger_uuid,
            "model_uuid": model_uuid
        }
    )

    payload = {
        "data": [
            {
                "d": dataset_graph_trigger_uuid,
                "i": indicator_graph_trigger_uuid,
                "m": {},
                "modelUuid": model_uuid,
                "o": object_graph_trigger_uuid,
                "v": {
                    "data": trigger,
                    "type": "number"
                }
            }
        ],
        "isManual": True
    }
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "diagram_trigger",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        if response_data:
            logger.info(
                "Diagram triggered",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "duration": round(duration, 3)
                }
            )
            return None
        else:
            logger.error(
                "No data in response",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "response": response.text[:200]
                }
            )
            return None

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


def clearFolderFlows(
        parent_folder_flow_uuid: str,
        project_uuid: str,
        token: str,
        request_id: str
):
    """Очищение папки с объектами потоков"""
    func_name = "clearFolderFlows"
    url = KS_SRV_URL + "/models/tree-get-down-flat"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid,
    }

    logger.info(
        "Starting to clear objects flows in folder",
        extra={
            "request_id": request_id,
            "function": func_name,
            "parent_folder_flow_uuid": parent_folder_flow_uuid
        }
    )

    payload = {
        "perPage": 50,
        "parentUuid": None,
        "nodeNum": 0,
        "nodeUuid": parent_folder_flow_uuid,
        "sortBy": "createdAt",
        "sortDesc": False,
        "filter": {
            "nodeTypes": [],
            "openedNodesUUIDs": []
        }
    }
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "create_flow_links",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

        if response_data:
            logger.info(
                "Objects with flows in the folder received to delete",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "duration": round(duration, 3)
                }
            )
            for item in response_data.get('data', []):
                deleteObject(item['uuid'], project_uuid, token, request_id)
            logger.info(
                "Flows objects deleted in the folder",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "duration": round(duration, 3)
                }
            )
            return None
        else:
            logger.warning(
                "No data in response",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "response": response.text[:200]
                }
            )
            return None

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


def deleteObject(
        object_uuid: str,
        project_uuid: str,
        token: str,
        request_id: str
):
    """Удаление объекта"""
    func_name = "deleteObject"
    url = KS_SRV_URL + "/models/delete-node"
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
        "X-Project-Uuid": project_uuid,
    }

    logger.debug(
        "Deleting object",
        extra={
            "request_id": request_id,
            "function": func_name,
            "object_uuid": object_uuid
        }
    )

    payload = {
        "uuid": object_uuid
    }
    try:
        start_time = time.time()
        response = requests.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
        duration = time.time() - start_time

        log_api_call(
            request_id,
            "delete_object",
            "POST",
            url,
            duration,
            status_code=response.status_code
        )

        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "")
        if "application/json" not in content_type:
            logger.error(
                f"Expected JSON, got {content_type!r}",
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Invalid response format from diagram service"
            )
        try:
            response_data = response.json()
            return None
        except ValueError as e:
            logger.error(
                "Malformed JSON in response",
                exc_info=e,
                extra={"path": url, "request_id": request_id}
            )
            raise HTTPException(
                status_code=502,
                detail="Malformed JSON in response from diagram service"
            )

    except requests.exceptions.Timeout:
        logger.error(
            "Request timed out",
            extra={
                "request_id": request_id,
                "function": func_name,
                "timeout": 10,
                "url": url
            }
        )
        return None
    except requests.exceptions.RequestException as e:
        logger.error(
            "Request failed",
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "url": url,
                "payload_size": len(json.dumps(payload))
            }
        )
        return None
    except Exception as e:
        logger.error(
            "Unexpected error getting details",
            exc_info=True,
            extra={
                "request_id": request_id,
                "function": func_name,
                "error": str(e),
                "traceback": traceback.format_exc()[:500]
            }
        )
        return None


@app.post('/generate-graph', status_code=status.HTTP_201_CREATED)
async def generate_graph(
        request: Request,  # Pydantic-модель
        http_request: HTTPRequest  # Starlette/FastAPI Request
):
    # Log the received request
    start_time = time.time()
    request_id = http_request.state.request_id
    func_name = "generate_graph"

    try:
        try:
            payload = await http_request.json()
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid JSON")
        # Логирование начала обработки запроса
        logger.info(
            "Starting diagram generation workflow",
            extra={
                "request_id": request_id,
                "function": func_name,
                "path": http_request.url.path,
                "client": f"{http_request.client.host}:{http_request.client.port}" if http_request.client else None,
                "input_parameters": request.dict(exclude_unset=True),
                "commit_sha": os.getenv("CI_COMMIT_SHORT_SHA", "unknown")[:9]
            }
        )
    except Exception as e:
        logger.error(
            "Failed to log request body",
            exc_info=True,
            extra={"request_id": request_id}
        )

    try:
        # Логирование конфигурации
        logger.info(
            "Service configuration",
            extra={
                "request_id": request_id,
                "ks_url": os.getenv("KS_SRV_URL"),
                "ks_login_present": bool(os.getenv("KS_SRV_LOGIN")),
                "ks_password_present": bool(os.getenv("KS_SRV_PASSWORD")),
                "service_port": 8000,
                "environment": os.getenv("ENV", "dev")
            }
        )
        logger.debug("Parsing and validating input", extra={"request_id": request_id, "function": func_name})

        # Accessing required attributes from the request object
        project_uuid = request.projectUuid
        model_uuid = request.modelUuid
        dataset_uuid = request.datasetUuid
        graph_model_uuid = request.graphModelUuid
        folder_uuid = request.folderUuid
        indicator_intsol_uuid = request.indicatorIntSolUuid
        indicator_grdata_uuid = request.indicatorGrDataUuid
        indicator_intpat_uuid = request.indicatorIntPatUuid
        indicator_deldata_uuid = request.indicatorDelDataUuid
        indicator_sourcesys_uuid = request.indicatorSourceSysUuid
        indicator_destinationsys_uuid = request.indicatorDestinationSysUuid
        indicator_graph_trigger_uuid = request.indicatorGraphTriggerUuid
        object_graph_trigger_uuid = request.objectGraphTriggerUuid
        dataset_graph_trigger_uuid = request.datasetGraphTriggerUuid
        source_class_relation_uuid = request.sourceClassRelationUuid
        destination_class_relation_uuid = request.destinationClassRelationUuid
        class_flow_union_object_uuid = request.classFlowUnionObjectUuid
        parent_folder_flow_uuid = request.parentFolderFlowUuid
        class_link_flow_uuid = request.classLinkFlowUuid
        class_flow_object_uuid = request.classFlowObjectUuid
        identifier_request = request.identifierRequest

        # Validate required fields
        required_fields = [
            'projectUuid',
            'modelUuid',
            'datasetUuid',
            'graphModelUuid',
            'folderUuid',
            'indicatorIntSolUuid',
            'indicatorGrDataUuid',
            'indicatorIntPatUuid',
            'indicatorDelDataUuid',
            'indicatorSourceSysUuid',
            'indicatorDestinationSysUuid',
            'indicatorGraphTriggerUuid',
            'objectGraphTriggerUuid',
            'datasetGraphTriggerUuid',
            'sourceClassRelationUuid',
            'destinationClassRelationUuid',
            'classFlowUnionObjectUuid',
            'parentFolderFlowUuid',
            'classLinkFlowUuid',
            'classFlowObjectUuid',
            'identifierRequest'
        ]
        missing_fields = [f for f in required_fields if not getattr(request, f, None)]
        if missing_fields:
            logger.error(
                "Request validation failed",
                extra={
                    "request_id": request_id,
                    "function": func_name,
                    "missing_fields": missing_fields
                }
            )
            raise HTTPException(status_code=400, detail={"error": f"Missing "
                                                                  f"fields: {', '.join(missing_fields)}"})

        logger.info("All required fields present", extra={"request_id": request_id, "function": func_name})

        # Access optional parameters with default values
        diagram_name = escape(request.diagramName)
        center_x = request.centerX
        center_y = request.centerY
        min_distance = request.minDistance
        object_width = request.objectWidth
        object_height = request.objectHeight
        object_uuid = request.objectUuid
        if request.ksUrl:
            global KS_SRV_URL
            KS_SRV_URL = request.ksUrl + "/api"
            # print(request.ksUrl)
        min_angle = request.minAngle
        max_iter = request.maxIter
        scale_factor_amp = request.scaleFactorAmp
        diagram_uuid = request.diagramUuid
        diagram_filter = request.filter
        object_request_uuid = request.objectRequestUuid
        identifier_request_type = request.identifierRequestType

        if not all([KS_SRV_URL, KS_SRV_LOGIN, KS_SRV_PASSWORD]):
            raise ValueError("Missing environment variables")

        # Логирование параметров проекта
        logger.info(
            "Project context",
            extra={
                "request_id": request_id,
                "project_uuid": project_uuid,
                "model_uuid": model_uuid,
                "dataset_uuid": dataset_uuid,
                "object_uuid": object_uuid
            }
        )

        # ======Аутентификация======
        try:
            token = getToken(request_id=request_id)
            logger.info(
                "Authentication successful",
                extra={"request_id": request_id}
            )
        except requests.exceptions.ConnectionError:
            logger.error(
                "API connection failed",
                extra={
                    "request_id": request_id,
                    "url": KS_SRV_URL + "/auth/login"
                }
            )
            raise HTTPException(
                status_code=503,
                detail={"error": "KS API unavailable"}
            )
        except requests.exceptions.HTTPError as e:
            status_code = e.response.status_code
            detail = "Invalid credentials" if status_code == 401 else f"HTTP error: {status_code}"
            logger.error(
                "Authentication failed",
                extra={
                    "request_id": request_id,
                    "status_code": status_code,
                    "error_detail": detail
                }
            )
            raise HTTPException(
                status_code=status_code,
                detail={"error": detail}
            )
        # ======Аутентификация======

        # Основная логика
        # Trigger diagram 0 to wait for graph creation to be done
        diagramTrigger(
            indicator_graph_trigger_uuid=indicator_graph_trigger_uuid,
            object_graph_trigger_uuid=object_graph_trigger_uuid,
            dataset_graph_trigger_uuid=dataset_graph_trigger_uuid,
            project_uuid=project_uuid,
            model_uuid=model_uuid,
            token=token,
            trigger=0,
            request_id=request_id
        )

        # Получение данных учитывая заявку
        if object_request_uuid:
            objects_data_results = getObjectsDetails(
                class_uuid=class_flow_object_uuid,
                model_uuid=model_uuid,
                dataset_uuid=dataset_uuid,
                indicator_intsol_uuid=indicator_intsol_uuid,
                indicator_grdata_uuid=indicator_grdata_uuid,
                indicator_intpat_uuid=indicator_intpat_uuid,
                indicator_deldata_uuid=indicator_deldata_uuid,
                indicator_sourcesys_uuid=indicator_sourcesys_uuid,
                indicator_destinationsys_uuid=indicator_destinationsys_uuid,
                source_class_relation_uuid=source_class_relation_uuid,
                destination_class_relation_uuid=destination_class_relation_uuid,
                project_uuid=project_uuid,
                token=token,
                request_id=request_id,
                identifier_request=identifier_request,
                object_request_uuid=object_request_uuid,
                identifier_request_type=identifier_request_type
            )
        # Получение данных
        else:
            objects_data_results = getObjectsDetails(
                class_uuid=class_flow_object_uuid,
                model_uuid=model_uuid,
                dataset_uuid=dataset_uuid,
                indicator_intsol_uuid=indicator_intsol_uuid,
                indicator_grdata_uuid=indicator_grdata_uuid,
                indicator_intpat_uuid=indicator_intpat_uuid,
                indicator_deldata_uuid=indicator_deldata_uuid,
                indicator_sourcesys_uuid=indicator_sourcesys_uuid,
                indicator_destinationsys_uuid=indicator_destinationsys_uuid,
                source_class_relation_uuid=source_class_relation_uuid,
                destination_class_relation_uuid=destination_class_relation_uuid,
                project_uuid=project_uuid,
                token=token,
                request_id=request_id,
                identifier_request=identifier_request
            )
        # print('objects_data_results: ', objects_data_results)
        if objects_data_results is None:
            logger.error(
                "Error getting objects_data_results from getObjectsDetails",
                extra={
                    "request_id": request_id,
                    "error_details": "Error getting objects_data_results from getObjectsDetails"
                }
            )
            raise HTTPException(
                status_code=404,
                detail="Error getting objects_data_results from getObjectsDetails"
            )
        # If diagram_uuid exists, do not create new
        if not diagram_uuid:
            # Create diagram with first layer
            diagram_uuid = createDiagram(
                diagram_name=diagram_name,
                folder_uuid=folder_uuid,
                model_uuid=graph_model_uuid,
                project_uuid=project_uuid,
                token=token,
                request_id=request_id
            )
            if not diagram_uuid:
                logger.error(
                    "Diagram creation failed",
                    extra={
                        "request_id": request_id,
                        "error_details": "Received empty UUID from createDiagram"
                    }
                )
                raise HTTPException(
                    status_code=404,
                    detail="Failed to create diagram with first layer"
                )
        else:
            # Clear diagram shapes
            clearDiagram(
                diagram_uuid=diagram_uuid,
                project_uuid=project_uuid,
                token=token,
                request_id=request_id
            )

        # Create graph
        if object_uuid:
            version = "v2"
            G, filtered_data = createGraph(
                data=objects_data_results,
                version=version,
                diagram_filter=diagram_filter,
                request_id=request_id
            )
        else:
            version = "v1"
            G, filtered_data = createGraph(
                data=objects_data_results,
                version=version,
                diagram_filter=diagram_filter,
                request_id=request_id
            )
        if G:
            logging.info(f"version: {version}")
            logging.info(f"Graph created.")
            logging.info(f"G: {G}")
        else:
            # Trigger diagram 1 when graph generation is completed to resolve bug
            diagramTrigger(
                indicator_graph_trigger_uuid=indicator_graph_trigger_uuid,
                object_graph_trigger_uuid=object_graph_trigger_uuid,
                dataset_graph_trigger_uuid=dataset_graph_trigger_uuid,
                project_uuid=project_uuid,
                model_uuid=model_uuid,
                token=token,
                trigger=1,
                request_id=request_id
            )
            logging.info(f"version: {version}")
            logger.error(
                "Error creating graph with createGraph",
                extra={
                    "request_id": request_id,
                    "error_details": "Error creating graph with createGraph"
                }
            )
            raise HTTPException(
                status_code=501,
                detail="Error creating graph with createGraph"
            )

        # Scale positions
        if version == "v2":
            scale_factor_amp *= 1.6
        scaled_pos = scalePositions(G, center_x, center_y, min_distance, object_width, object_height,
                                    scale_factor_amp, min_angle, max_iter)
        if not scaled_pos:
            raise HTTPException(
                status_code=501,
                detail="Error scale positions"
            )
        # print("scaled_pos: ", scaled_pos)

        # Calculate edges thickness
        thickness_map, direction_map = calculateEdgeThickness(G, version)
        if not thickness_map:
            raise HTTPException(
                status_code=501,
                detail="Error calculate edges thickness"
            )
        if not direction_map:
            raise HTTPException(
                status_code=501,
                detail="Error calculate edges directions"
            )
        # print("thickness_map: ", thickness_map)
        # print("direction_map: ", direction_map)

        # Get nodes names
        index = 2
        nodes = list(G.nodes())
        nodes_names = getNodeName(
            nodes_uuids=nodes,
            project_uuid=project_uuid,
            token=token,
            request_id=request_id
        )
        # print("nodes: ", nodes)
        # print("nodes_names: ", nodes_names)
        if not nodes_names:
            raise HTTPException(
                status_code=404,
                detail="Error getting nodes names"
            )

        # Colors for edges
        color_map = {
            'SAP PI': '#EC6A61',  # red
            'Direct': '#015FFF',  # blue
            'Apache Airflow': '#16B1A2',  # green
            'SAP DS': '#F9C546',  # yellow
            'Datareon': '#A556BA',  # purple
            'Manual': '#808080'  # grey
        }

        if version == "v2":
            # Фильтрация thickness_map
            thickness_map_v2 = {
                k: v for k, v in thickness_map.items()
                if k[0] == object_uuid or k[1] == object_uuid
            }
            # Извлечение всех уникальных uuid из thickness_map_v2
            unique_uuids = set()
            # Unpack only source and target, ignore metadata
            for (source, target, *_), _ in thickness_map_v2.items():
                unique_uuids.add(source)
                unique_uuids.add(target)
            # Фильтрация pos
            scaled_pos_v2 = {k: v for k, v in scaled_pos.items() if k in unique_uuids}
            # Фильтрация nodes_names
            nodes_names_v2 = [node for node in nodes_names if node['uuid'] in unique_uuids]
            # Вывод результатов
            # print("thickness_map_v2:", thickness_map_v2)
            # print("scaled_pos_v2:", scaled_pos_v2)
            # print("nodes_names_v2:", nodes_names_v2)
            # Чистка папки с объектами объединяющие потоки
            clearFolderFlows(
                parent_folder_flow_uuid=parent_folder_flow_uuid,
                project_uuid=project_uuid,
                token=token,
                request_id=request_id
            )
            # Generate shapes data for nodes and edges
            shapes_data = generateShapesData(G, scaled_pos_v2, nodes_names_v2, thickness_map_v2,
                                             direction_map, color_map,
                                             object_width, object_height, index, version,
                                             filtered_data, class_flow_union_object_uuid, model_uuid,
                                             parent_folder_flow_uuid, class_link_flow_uuid, project_uuid,
                                             token, object_uuid, request_id)
            if not shapes_data:
                raise HTTPException(
                    status_code=501,
                    detail="Error generate shapes data for nodes and edges"
                )
        else:
            # Generate shapes data for nodes and edges
            shapes_data = generateShapesData(G, scaled_pos, nodes_names, thickness_map, direction_map, color_map,
                                             object_width, object_height, index, version,
                                             filtered_data, class_flow_union_object_uuid, model_uuid,
                                             parent_folder_flow_uuid, class_link_flow_uuid, project_uuid,
                                             token, request_id)
            if not shapes_data:
                raise HTTPException(
                    status_code=501,
                    detail="Error generate shapes data for nodes and edges"
                )
        # print('shapes_data: ', shapes_data)

        # Add shapes to the diagram
        addShapes(
            diagram_uuid=diagram_uuid,
            project_uuid=project_uuid,
            model_uuid=model_uuid,
            token=token,
            shapes_data=shapes_data,
            version=version,
            request_id=request_id
        )

        # Trigger diagram 1 when graph generation is completed
        diagramTrigger(
            indicator_graph_trigger_uuid=indicator_graph_trigger_uuid,
            object_graph_trigger_uuid=object_graph_trigger_uuid,
            dataset_graph_trigger_uuid=dataset_graph_trigger_uuid,
            project_uuid=project_uuid,
            model_uuid=model_uuid,
            token=token,
            trigger=1,
            request_id=request_id
        )

        # Логирование результата
        result_data = {
            "diagram_uuid": diagram_uuid,
            "shapes_created": len(shapes_data)
        }
        logger.info(
            "Graph generation completed successfully",
            extra={
                "request_id": request_id,
                "execution_time_sec": round(time.time() - start_time, 3),
                "result": result_data
            }
        )
        return {
            "status": "success",
            "diagram_uuid": diagram_uuid,  # Generated diagram uuid
            "message": 'Graph generated successfully.',
            "ksUrl": KS_SRV_URL,
            "projectUuid": project_uuid,
            "modelUuid": model_uuid,
            "datasetUuid": dataset_uuid,
            "graphModelUuid": graph_model_uuid,
            "folderUuid": folder_uuid,
            "indicatorIntSolUuid": indicator_intsol_uuid,
            "indicatorGrDataUuid": indicator_grdata_uuid,
            "indicatorIntPatUuid": indicator_intpat_uuid,
            "indicatorDelDataUuid": indicator_deldata_uuid,
            "indicatorSourceSysUuid": indicator_sourcesys_uuid,
            "indicatorDestinationSysUuid": indicator_destinationsys_uuid,
            "indicatorGraphTriggerUuid": indicator_graph_trigger_uuid,
            "objectGraphTriggerUuid": object_graph_trigger_uuid,
            "datasetGraphTriggerUuid": dataset_graph_trigger_uuid,
            "sourceClassRelationUuid": source_class_relation_uuid,
            "destinationClassRelationUuid": destination_class_relation_uuid,
            "classFlowUnionObjectUuid": class_flow_union_object_uuid,
            "parentFolderFlowUuid": parent_folder_flow_uuid,
            "classLinkFlowUuid": class_link_flow_uuid,
            "diagramName": diagram_name,
            "classFlowObjectUuid": class_flow_object_uuid,
            "centerX": center_x,
            "centerY": center_y,
            "minDistance": min_distance,
            "objectWidth": object_width,
            "objectHeight": object_height,
            "objectUuid": object_uuid,
            "filter": diagram_filter,
            **result_data
        }

    except HTTPException as he:
        logger.error(
            "Request processing failed",
            extra={
                "request_id": request_id,
                "status_code": he.status_code,
                "detail": he.detail,
                "execution_time_sec": round(time.time() - start_time, 3)
            }
        )
        raise
    except Exception as e:
        logger.critical(
            "Critical error during processing",
            exc_info=True,
            extra={
                "request_id": request_id,
                "error": str(e),
                "traceback": traceback.format_exc(),
                "execution_time_sec": round(time.time() - start_time, 3)
            }
        )
        raise HTTPException(
            status_code=500,
            detail={"error": "Internal server error"}
        )


@app.get('/healthcheck/status')
async def healthcheck():
    logger.info("Healthcheck requested")
    return 'OK'

@app.get('/healthcheck/ks-api-test')
async def healthcheck_ks_api_test():
    ks_api_test_response=requests.get(KS_SRV_URL)
    logging.info(f"ks-api-test response: {ks_api_test_response}")
    return "KS API response: "+ ks_api_test_response.text

if __name__ == "__main__":
    uvicorn.run("server:app", host="0.0.0.0", port=8000, reload=True)
