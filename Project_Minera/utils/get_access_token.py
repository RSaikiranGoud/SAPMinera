import requests
import logging
import time

def get_access_token(client_id, client_secret):

    token_url = "https://api.ariba.com/v2/oauth/token"

    try:
        response = requests.post(
            token_url,
            data={"grant_type": "client_credentials"},
            auth=(client_id, client_secret),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=10
            )
        
        response.raise_for_status()

        token_data = response.json()
        access_token = { 
            "token": token_data["access_token"], 
            "expire_time": int(time.time() * 1000) + (token_data["expires_in"] * 1000)
            }
        print("Access token fetched")

        return access_token
    
    except requests.exceptions.RequestException as e:
        print(f"Error: {e}")
        return ""