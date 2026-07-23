import requests
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

API_URL = "http://localhost:3000/api/tasks"
TOTAL_TASKS = 20


def submit_task(index):
    """Submits a single task and returns its UUID."""
    payload = {"payload": f"Batch task {index + 1}"}
    response = requests.post(
        API_URL, json=payload, headers={"Content-Type": "application/json"}
    )
    response.raise_for_status()
    return response.json()["task_id"]


def check_status(task_id):
    """Fetches the current status of a given task UUID."""
    response = requests.get(f"{API_URL}/{task_id}")
    response.raise_for_status()
    return response.json()["status"]


def run_test():
    print(f"\n🚀 [1/4] Submitting {TOTAL_TASKS} tasks rapidly...")
    task_ids = []

    # Submit all tasks concurrently to hammer the API
    with ThreadPoolExecutor(max_workers=TOTAL_TASKS) as executor:
        futures = [executor.submit(submit_task, i) for i in range(TOTAL_TASKS)]
        for future in futures:
            task_ids.append(future.result())

    print(f"✅ Submitted {len(task_ids)} tasks successfully.")

    # Wait 1 second to let the worker start processing a few tasks
    time.sleep(1)

    print("\n💥 [2/4] Stopping worker container mid-execution...")
    subprocess.run(["docker", "compose", "stop", "worker"], check=True)

    print("\n⏳ Waiting 12 seconds to ensure tasks exceed the Redis idle timeout...")
    time.sleep(12)

    print("\n🔄 [3/4] Restarting worker container...")
    subprocess.run(["docker", "compose", "start", "worker"], check=True)

    print("\n🔍 [4/4] Polling task statuses until all are resolved...")
    unresolved_count = TOTAL_TASKS

    while unresolved_count > 0:
        time.sleep(2)  # Poll every 2 seconds

        statuses = []
        with ThreadPoolExecutor(max_workers=TOTAL_TASKS) as executor:
            futures = [executor.submit(check_status, tid) for tid in task_ids]
            for future in futures:
                statuses.append(future.result())

        # Normalize casing just in case (e.g., 'Queued' -> 'QUEUED')
        upper_statuses = [s.upper() for s in statuses]

        completed = sum(1 for s in upper_statuses if s in ["COMPLETED", "FAILED"])
        in_flight = sum(1 for s in upper_statuses if s in ["PROCESSING", "QUEUED"])

        print(
            f"Status Check: {completed}/{TOTAL_TASKS} resolved ({in_flight} in progress)..."
        )

        if in_flight == 0:
            unresolved_count = 0

    print("\n🎉 RELIABILITY TEST PASSED: No tasks stuck in QUEUED or PROCESSING!")


if __name__ == "__main__":
    try:
        run_test()
    except Exception as e:
        print(f"\n❌ Test failed: {e}")
        exit(1)
