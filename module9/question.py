def generate_spark_submit_command(spec):
     command = [
        "spark-submit",
        "--master", spec["master"],
        "--deploy-mode", spec["deploy_mode"],
        "--executor-memory", spec["executor_memory"],
        "--executor-cores", str(spec["executor_cores"]),
        "--num-executors", str(spec["num_executors"])
    ]
     
     if spec.get("py_files"):
          command.extend(["--py-files", ",".join(spec["py_files"])])

     if spec.get("conf"):
         for key, value in spec.get("conf").items():
          command.extend(["--conf", f"{key}={value}"])

     command.append(spec["app_file"])

     if spec.get("args"):
         command.extend(spec.get("args", []))

     result = " ".join(command)

     return result
          

    

spec = {
    "app_file": "main.py",
    "py_files": ["analytics.py", "clean.py"],
    "master": "local[2]",
    "deploy_mode": "cluster",
    "executor_memory": "4g",
    "executor_cores": 2,
    "num_executors": 4,
    "conf": {

    },
    "args": ["--input", "appointments.csv"]
}

print(generate_spark_submit_command(spec))