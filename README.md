##### **EDA 2 Dog Breed Classification Pipeline**

###### **What this coursework is about**

This coursework is used to provision and run a dog breed classification pipeline using CWL, Spark, PostgreSQL, Flask, Prometheus, and Grafana. Precondition for this pipeline to work: I assume all future datasets will be in the same format as the dataset in https://www.kaggle.com/datasets/lextoumbourou/dogs-world



###### **What runs on each machine**

**Host**: Spark master, PostgreSQL, CWL runner, Flask web UI, Prometheus, Grafana

**Worker** **1**: used as dataset staging node
**Worker** **1-4**: Spark inference workers



**Tools used:
Terraform**: creates the VMs  
**Ansible**: configures Spark, monitoring, Postgres DB, ML models, CWL workflow, and web UI
**Spark**: schedules and distributes inference work across worker nodes

**CWL**: defines the pipeline workflow, executed using cwltool
**PostgreSQL**: stores workflow runs, manifests, and inference results
**Flask** **web** **UI**: allows user to start jobs and shows progress

**Gunicorn**: hosts my Flask app
**Prometheus** + **Grafana**: monitoring machine resource usage



###### **How to use/set up?**

**for machines (host + 4 workers) run the following command:**
cd EDA2cw/build\_cluster
terraform init
terraform apply



**to provision each machines run:**
cd EDA2cw/ansible
ansible-playbook -i inventory.ini playbooks/00-common.yml
ansible-playbook -i inventory.ini playbooks/01-spark.yml
ansible-playbook -i inventory.ini playbooks/02-monitoring.yml
...
ansible-playbook -i inventory.ini playbooks/12-webui.yml



###### **IP address of each machine:**

\[cnc]

host = 10.134.12.33



\[workers]

worker-01 = 10.134.12.83

worker-02 = 10.134.12.86

worker-03 = 10.134.12.53

worker-04 = 10.134.12.32



###### **Accessing the Web UI and Monitoring:**

(run the following commands in your own machine that has ssh access to my host and workers; keep in mind you need to have "Host condenser" in config or the command will not work)


in your config at .ssh 
**Host condenser**

&#x20; **HostName ssh.condenser.arc.ucl.ac.uk**

&#x20; **User cloud-user**

&#x20; **CertificateFile \~/.ssh/<your\_signed\_cert\_file\_name>**

&#x20; **IdentityFile \~/.ssh/<your\_private\_key\_file\_name>**



###### **How to start job:**

###### **Step 1:**

In your own machine run:

ssh -L 5000:localhost:5000 -L 3000:localhost:3000 -L 9090:localhost:9090 -J condenser almalinux@10.134.12.33



###### **Step 2:**

In your web browser put:

http://localhost:5000/



###### **Step 3:**

In Web UI choose a model \& write a limit for how many image to process, if blank then its going for a full run.



###### **Monitoring (only works if completed step 1):**

**Grafana:**

http://localhost:3000/d/rYdddlPWk/node-exporter-full?orgId=1\&from=now-24h\&to=now\&refresh=1m



**Grafana 24h stress test resource snapshot:**
http://localhost:3000/dashboard/snapshot/XfiWZsXn74XLpNb8ArG2781LLCsyb4om



**Prometheus (No custom queries created):**

http://localhost:9090





###### 



