#!/bin/bash
# Run once on a fresh server EC2 instance (Amazon Linux 2023).
# Installs Java 17 and Tomcat 9 (javax.servlet) into /opt/tomcat9, the path deploy-server.sh uses.
set -e

TOMCAT_VERSION=9.0.96

sudo dnf install -y java-17-amazon-corretto-headless

if [ ! -d /opt/tomcat9 ]; then
  curl -fsSL -o /tmp/tomcat.tar.gz \
    "https://archive.apache.org/dist/tomcat/tomcat-9/v$TOMCAT_VERSION/bin/apache-tomcat-$TOMCAT_VERSION.tar.gz"
  sudo mkdir -p /opt/tomcat9
  sudo tar -xzf /tmp/tomcat.tar.gz -C /opt/tomcat9 --strip-components=1
  sudo chown -R ec2-user:ec2-user /opt/tomcat9
  rm -rf /opt/tomcat9/webapps/{docs,examples,host-manager,manager}
fi

java -version
echo "Tomcat installed in /opt/tomcat9. Next: ./deploy-server.sh <key.pem> <host>"
