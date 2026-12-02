import requests
import os
from dotenv import load_dotenv
import logging
# import sys
# from pathlib import Path

# root_dir = Path(__file__).resolve().parent.parent
# sys.path.append(str(root_dir))

from utils.get_access_token import get_access_token

load_dotenv(dotenv_path=f"./sourcing_project/.env.sourcingproject")
# load_dotenv(dotenv_path=f"{root_dir}/sourcing_project/.env.sourcingproject")

def fetch_sourcing_project(path, additional_params):
    base_URL="https://openapi.ariba.com/api/sourcing-project-management/v2/prod"

    client_id = os.getenv("SP_CLIENT_ID_T")
    client_secret = os.getenv("SP_CLIENT_SECRET_T")
    api_key = os.getenv("API_KEY_T")

    access_token = get_access_token(client_id, client_secret)

    # Exit if couldn't get the access token
    if access_token == "":
        return []

    headers = {
        "Authorization": f"Bearer {access_token}",
        "apiKey": api_key
    } 

    params = {
        "realm": os.getenv("REALM_T"),
        "user": "914222",
        "passwordAdapter": "PasswordAdapter1",
        **additional_params
    }

    try:
        response = requests.get(
            url=base_URL+path,
            headers=headers,
            params=params,
            timeout=10)

        response.raise_for_status()
        data = response.json()

        return data

    except requests.exceptions.RequestException as e:
        print(f"Error in Sourcing Project API: {e}")
        return []
    except Exception as e:
        print(f"Error in Sourcing Project Function: {e}")
        return []
      
