import json
import requests
from airflow.models import Variable

def get_rockets(**kwargs):
    # Get variables at runtime
    base_path = Variable.get("launches_base_path")
    json_filename = Variable.get("launches_json_filename")
    
    json_path = f"{base_path}/{json_filename}"
    
    # Read the JSON file
    with open(json_path) as file:
        launches = json.load(file)

    image_urls = []
    for launch in launches.get("results", []):
        image = launch.get("image")
        if image:                     # Only add if image exists and is not None/empty
            image_urls.append(image)

    print(f"Found {len(image_urls)} image URLs to download")

    # Download images
    for image_url in image_urls:
        try:
            response = requests.get(image_url, timeout=30)
            response.raise_for_status()
            
            image_filename = image_url.split("/")[-1]
            target_file = f"{base_path}/{image_filename}"
            
            with open(target_file, "wb") as file:
                file.write(response.content)
                
            print(f"Downloaded: {image_filename}")
            
        except Exception as e:
            print(f"Failed to download {image_url}: {e}")

    print(f"Download completed. Total images saved: {len(image_urls)}")