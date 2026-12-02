import requests
import os
from dotenv import load_dotenv

load_dotenv(".env.supplier")

def fetch_supplier_data():
    base_url = "https://openapi.ariba.com/api/supplierdatapagination/v4/prod"

    
