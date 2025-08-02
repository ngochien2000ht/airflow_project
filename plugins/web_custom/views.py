import os
from flask import Blueprint, request, jsonify
from airflow.www.app import csrf
from airflow.models.dagbag import DagBag  

UPLOAD_FOLDER = "/opt/airflow/templates/uploads"

upload_bp = Blueprint("upload", __name__, template_folder="templates")

@upload_bp.route("/upload/<dag_id>", methods=["POST"])
@csrf.exempt
def upload_file(dag_id):
    """Chỉ cho phép upload nếu tên file đúng theo DAG."""
    try:
        if "file" not in request.files:
            return jsonify({"success": False, "message": "No file uploaded"}), 400

        file = request.files["file"]
        if file.filename == "":
            return jsonify({"success": False, "message": "No selected file"}), 400

        dag_bag = DagBag()
        dag = dag_bag.get_dag(dag_id)

        if not dag:
            return jsonify({"success": False, "message": "DAG not found"}), 404

        expected_filename = dag.default_args.get("expected_filename") 
        folder = dag.default_args.get("folder_template") 
        full_folder = os.path.join(UPLOAD_FOLDER, folder)
        if not os.path.exists(full_folder):
            os.makedirs(full_folder)  

        if file.filename != expected_filename:
            return jsonify({"success": False, "message": f"Invalid file name! Expected: {expected_filename}"}), 400

        filepath = os.path.join(full_folder, file.filename)
        file.save(filepath)
        return jsonify({"success": True, "message": "File uploaded successfully!"})

    except Exception as e:
        return jsonify({"success": False, "message": f"Server error: {str(e)}"}), 500
