# demo_data_quality.py - Automated demo script for data quality validation
import subprocess
import time
import sys
import os

def run_command(cmd, description):
    """Run command and display description"""
    print(f"\n🚀 {description}")
    print(f"Command: {cmd}")
    print("-" * 50)
    
    try:
        if isinstance(cmd, str):
            result = subprocess.run(cmd, shell=True, check=True, 
                                  capture_output=True, text=True)
        else:
            result = subprocess.run(cmd, check=True, 
                                  capture_output=True, text=True)
        
        if result.stdout:
            print("STDOUT:", result.stdout)
        if result.stderr:
            print("STDERR:", result.stderr)
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ Error: {e}")
        if e.stdout:
            print("STDOUT:", e.stdout)
        if e.stderr:
            print("STDERR:", e.stderr)
        return False

def check_docker():
    """Check if Docker is running"""
    try:
        result = subprocess.run(["docker", "ps"], capture_output=True, text=True)
        return result.returncode == 0
    except FileNotFoundError:
        return False

def main():
    print("🎯 Data Quality Validation Demo - Real-time Mode")
    print("=" * 60)
    
    # Check Docker
    if not check_docker():
        print("❌ Docker is not running. Please start Docker Desktop.")
        return
    
    print("✅ Docker is running")
    
    # 1. Start infrastructure
    print("\n📦 Starting Kafka infrastructure...")
    if not run_command("docker compose up -d", "Starting Redpanda + Console"):
        print("❌ Cannot start infrastructure")
        return
    
    print("⏳ Waiting for Kafka to start...")
    time.sleep(10)
    
    # 2. Check if topics exist
    print("\n🔍 Checking Kafka topics...")
    run_command("docker exec -it dataa-redpanda-1 rpk topic list", "List topics")
    
    # 3. Start dirty producer (background)
    print("\n📊 Starting dirty data producer...")
    print("💡 Dirty producer will run in background")
    print("💡 Dirty data ratio: 30%")
    
    producer_process = subprocess.Popen([
        sys.executable, "dirty_producer.py"
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    
    print("✅ Dirty producer started (PID: {})".format(producer_process.pid))
    
    # 4. Start processor (foreground to see logs)
    print("\n⚙️ Starting KPI processor with validation...")
    print("💡 Processor will validate and filter dirty data")
    print("💡 Stats will be logged every 15 seconds")
    print("💡 Processor logs will be displayed here for debugging")
    print("💡 Window size: 1 minute (instead of 5 minutes)")
    
    processor_process = subprocess.Popen([
        sys.executable, "processor_kpi.py"
    ])  # Don't capture output to see logs
    
    print("✅ Processor started (PID: {})".format(processor_process.pid))
    
    # 5. Start dashboard (background)
    print("\n📈 Starting Streamlit dashboard...")
    print("💡 Dashboard will automatically open in browser")
    
    dashboard_process = subprocess.Popen([
        sys.executable, "-m", "streamlit", "run", "dashboard.py"
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    
    print("✅ Dashboard started (PID: {})".format(dashboard_process.pid))
    
    # 6. Show status và URLs
    print("\n" + "="*60)
    print("🚀 ALL SERVICES RUNNING!")
    print("="*60)
    print("📊 Dashboard: http://localhost:8501")
    print("🔍 Kafka Console: http://localhost:8080")
    print("📈 Data Quality Stats: Check processor logs below")
    print("\n💡 Press Ctrl+C to stop all services")
    print("="*60)
    
    # 7. Monitor processes and display logs
    try:
        print("\n📋 Monitoring processes...")
        print("-" * 60)
        print("💡 Processor logs will be displayed above")
        print("💡 Press Ctrl+C to stop all services")
        print("-" * 60)
        
        while True:
            # Check if processes are still running
            if producer_process.poll() is not None:
                print("❌ Dirty producer stopped unexpectedly")
                break
            
            if processor_process.poll() is not None:
                print("❌ Processor stopped unexpectedly")
                break
            
            if dashboard_process.poll() is not None:
                print("❌ Dashboard stopped unexpectedly")
                break
            
            # Sleep for a bit before checking again
            time.sleep(5)
            
            # Show status every 30 seconds
            if int(time.time()) % 30 == 0:
                print(f"\n⏰ {time.strftime('%H:%M:%S')} - All services running...")
                print("💡 Check dashboard at http://localhost:8501")
                print("💡 Check Kafka console at http://localhost:8080")
                print("💡 Watch processor logs above for data quality stats")
        
    except KeyboardInterrupt:
        print("\n🛑 Demo interrupted by user")
    
    finally:
        # Cleanup
        print("\n🧹 Cleaning up all services...")
        
        # Kill all processes
        processes = [
            ("Dirty Producer", producer_process),
            ("Processor", processor_process), 
            ("Dashboard", dashboard_process)
        ]
        
        for name, process in processes:
            try:
                if process.poll() is None:  # Still running
                    process.terminate()
                    print(f"✅ {name} stopped")
                else:
                    print(f"ℹ️ {name} already stopped")
            except Exception as e:
                print(f"❌ Error stopping {name}: {e}")
        
        # Wait a bit for graceful shutdown
        time.sleep(2)
        
        # Force kill if needed
        for name, process in processes:
            try:
                if process.poll() is None:
                    process.kill()
                    print(f"🔪 {name} force killed")
            except:
                pass
        
        # Show final stats
        print("\n📊 Final Kafka topics status:")
        run_command("docker exec -it dataa-redpanda-1 rpk topic list", "List topics")
        
        print("\n🎉 Demo completed!")
        print("\n📝 Services that were running:")
        print("1. Dirty Producer (30% dirty data)")
        print("2. KPI Processor (with validation)")
        print("3. Streamlit Dashboard")
        print("4. Kafka Infrastructure")

if __name__ == "__main__":
    main()
