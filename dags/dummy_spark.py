# dummy spark submit job
if __name__ == "__main__":
    import sys
    print("Dummy spark job ran. Args:", sys.argv)
    
    # Simulate deliberate execution failures
    for arg in sys.argv:
        if "fail" in arg.lower():
            print(f"DELIBERATE FAILURE triggered for argument: {arg}")
            sys.exit(1)
            
    print("SUCCESS")
    sys.exit(0)
