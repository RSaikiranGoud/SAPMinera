import requests
import logging
import os
import time
from dotenv import load_dotenv
from utils.get_access_token import get_access_token

load_dotenv(dotenv_path=f"./contract_compliance/.env.contractcompliance")

class ContractCompliance:

    def __init__(self):
        self.__base_URL_T="https://openapi.ariba.com/api/contract-compliance/v1/sandbox"
        self.__api_key = os.getenv("API_KEY_T")

        self.__get_new_token() # getting a new token at time of object creation

    ## Fetch access token
    def __get_new_token(self):
        client_id = os.getenv("CC_CLIENT_ID_T")
        client_secret = os.getenv("CC_CLIENT_SECRET_T")

        self.__access_token = get_access_token(client_id, client_secret)

    def fetch_contract_compliance(self, path, additional_params):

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
            **additional_params
        }

        try:
            response = requests.get(
                url=self.__base_URL_T+path,
                headers=headers,
                params=params,
                timeout=10)

            response.raise_for_status()
            data = response.json()

            return data

        except requests.exceptions.RequestException as e:
            print(f"Error in Sourcing Project API: {e}")
            print(response)
            return []
        except Exception as e:
            print(f"Error in Sourcing Project Function: {e}")
            return []
      

