import requests
import os
from dotenv import load_dotenv
import logging
import time
from utils.get_access_token import get_access_token
import pandas as pd

load_dotenv(dotenv_path=f"./sourcing_project/.env.sourcingproject")

class SorucingProject:

    def __init__(self):
        self.__base_URL="https://openapi.ariba.com/api/sourcing-project-management/v2/prod"
        self.__api_key = os.getenv("SP_API_KEY_T")

        self.__get_new_token() # getting a new token at time of object creation

    ## Fetch access token
    def __get_new_token(self):
        client_id = os.getenv("SP_CLIENT_ID_T")
        client_secret = os.getenv("SP_CLIENT_SECRET_T")

        self.__access_token = get_access_token(client_id, client_secret)

    def fetch_sourcing_project(self, path, additional_params):

        # Fetch new token if the old one expires
        if int(time.time() * 1000) >= self.__access_token["expire_time"]:
            self.__get_new_token()

        # Exit if couldn't get the access token
        if self.__access_token["token"] == "":
            print("Access token variable is empty!!")
            return []

        headers = {
            "Authorization": f"Bearer {self.__access_token["token"]}",
            "apiKey": self.__api_key
        } 

        params = {
            "realm": os.getenv("REALM_T"),
            "user": "914222",
            "passwordAdapter": "PasswordAdapter1",
            **additional_params
        }

        try:
            response = requests.get(
                url=self.__base_URL+path,
                headers=headers,
                params=params,
                timeout=10)

            response.raise_for_status()
            data = response.json()

            return data

        except requests.exceptions.RequestException as e:
            print(f"Error in Sourcing Project API: {e}")
            print(f"Error Response: {response.json()}")
            return None
        except Exception as e:
            print(f"Error in Sourcing Project Function: {e}")
            return None
    
    def export_to_excel(self, data, name):
        pd.json_normalize(data).to_excel(f"./sourcing_project/data/{name}.xlsx", index=False)
