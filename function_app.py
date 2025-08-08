import io
import os
import azure.functions as func
import json
import logging
import requests
import random
import pandas as pd

from dotenv import load_dotenv
from azure.storage.blob import BlobServiceClient

app = func.FunctionApp()
load_dotenv()

logging.basicConfig( level=logging.INFO )
logger = logging.getLogger(__name__)

DOMAIN = os.getenv("DOMAIN")
AZURE_STORAGE_CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
BLOB_CONTAINER_NAME = os.getenv("BLOB_CONTAINER_NAME")
STORA_ACCOUNT_NAME = os.getenv("STORA_ACCOUNT_NAME")

@app.queue_trigger(
    arg_name="azqueue"
    , queue_name="requests"
    , connection="QueueAzureWebJobsStorage"
)
def QueueTriggerPokeReport(azqueue: func.QueueMessage):
    body = azqueue.get_body().decode('utf-8')
    record = json.loads(body)
    id = record[0]["id"]

    update_request( id , "inprogress" )
    request_info = get_request(id)
    pokemons = get_pokemons( request_info[0]["type"] )

    # Obtener sample_size desde la base de datos
    sample_size = request_info[0]["sample_size"]
    if sample_size is not None:
        try:
            sample_size = int(sample_size)
            if 0 < sample_size < len(pokemons):
                pokemons = random.sample(pokemons, sample_size)
        except Exception as e:
            logger.warning(f"Valor inválido para sample_data: {sample_size}. Se usarán todos los registros.")

    pokemon_bytes = generate_csv_to_blob( pokemons )
    blob_name = f"poke_report_{id}.csv"
    upload_csv_to_blob( blob_name=blob_name, csv_data=pokemon_bytes )
    logger.info( f"Archivo {blob_name} se subio con exito" )

    url_completa = f"https://{STORA_ACCOUNT_NAME}.blob.core.windows.net/{BLOB_CONTAINER_NAME}/{blob_name}"
    update_request( id , "completed", url_completa )

def update_request( id: int, status: str, url: str = None ) -> dict:
    payload = {
        "status": status
        , "id": id
    }
    if url:
        payload["url"] = url

    reponse = requests.put( f"{DOMAIN}/api/request" , json=payload )
    return reponse.json()

def get_request(id: int) -> dict:
    reponse = requests.get( f"{DOMAIN}/api/request/{id}"  )
    return reponse.json()

def get_pokemons( type: str ) -> dict:
    pokeapi_url = f"https://pokeapi.co/api/v2/type/{type}"
    response = requests.get(pokeapi_url, timeout=3000)
    data = response.json()
    pokemon_entries = data.get("pokemon", [] )
    return [ p["pokemon"] for p in pokemon_entries ]

def generate_csv_to_blob(pokemon_list: list) -> bytes:
    detailed_pokemons = []
    for p in pokemon_list:
        try:
            resp = requests.get(p["url"], timeout=10)
            if resp.status_code != 200:
                logger.warning(f"No se pudo obtener detalles para {p['name']}")
                continue
            poke_data = resp.json()
            stats = {stat['stat']['name']: stat['base_stat'] for stat in poke_data.get('stats', [])}
            abilities = poke_data.get('abilities', [])
            first_ability = abilities[0]['ability']['name'] if abilities else None

            detailed_pokemons.append({
                "name": p["name"],
                "url": p["url"],
                "HP": stats.get("hp"),
                "Attack": stats.get("attack"),
                "Defense": stats.get("defense"),
                "Special Attack": stats.get("special-attack"),
                "Special Defense": stats.get("special-defense"),
                "Speed": stats.get("speed"),
                "Ability": first_ability,
                "Height": poke_data.get("height")
            })
        except Exception as e:
            logger.error(f"Error obteniendo detalles de {p['name']}: {e}")
            continue

    df = pd.DataFrame(detailed_pokemons)
    output = io.StringIO()
    df.to_csv(output, index=False, encoding='utf-8')
    csv_bytes = output.getvalue().encode('utf-8')
    output.close()
    return csv_bytes

def upload_csv_to_blob( blob_name: str, csv_data: bytes ):
    try:
        blob_service_client = BlobServiceClient.from_connection_string( AZURE_STORAGE_CONNECTION_STRING)
        blob_client = blob_service_client.get_blob_client( container = BLOB_CONTAINER_NAME, blob=blob_name )
        blob_client.upload_blob( csv_data , overwrite=True )
    except Exception as e:
        logger.error(f"Error al subir el archivo {e} ")
        raise