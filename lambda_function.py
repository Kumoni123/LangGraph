import json
import os
from src.graph_pipeline import build_graph

def lambda_handler(event, context):

    print("Evento recibido:", event)

    graph = build_graph()

    # Lee parámetros enviados al Lambda
    s3_bucket = event.get("s3_bucket")
    s3_prefix = event.get("s3_prefix")

    state = {
        "s3_bucket": s3_bucket,
        "s3_prefix": s3_prefix
    }

    try:
        result = graph.invoke(state)
        print("Pipeline completado:", result)

        return {
            "statusCode": 200,
            "body": json.dumps({"message": "Pipeline ejecutado correctamente"})
        }

    except Exception as e:
        print("Error ejecutando pipeline:", e)
        return {
            "statusCode": 500,
            "body": json.dumps({"error": str(e)})
        }


if __name__ == "__main__":
    # Evento de prueba local
    event = {
        "s3_bucket": "belc-bigdata-models-dlk-qas",
        "s3_prefix": "pcd_model/datatrain/fr/train/codpais=PA/aniocampana=202508/"
    }

    print(lambda_handler(event, None))
