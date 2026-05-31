"""BenchParallel — Flask dashboard for Parallel Log Analysis Engine."""
from flask import Flask, render_template, request, jsonify
from runner import PIPELINE_VARIANTS, list_data_files, run_bench

app = Flask(__name__)


@app.route("/")
def index():
    return render_template(
        "index.html",
        files=list_data_files(),
        variants=PIPELINE_VARIANTS,
    )


@app.route("/bench", methods=["POST"])
def bench():
    try:
        payload  = request.get_json(force=True) or {}
        files    = payload.get("files") or []
        workers  = int(payload.get("workers", 4))
        variants = payload.get("variants") or list(PIPELINE_VARIANTS.keys())
        if not files:
            return jsonify({"error": "No files selected"}), 400
        result = run_bench(files, workers, variants)
        return jsonify(result)
    except Exception as e:
        return jsonify({"error": str(e)}), 400


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
