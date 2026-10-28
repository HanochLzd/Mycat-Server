
# 主要支持达梦数据库

## feature
- 支持schema table的uniqueIndex配置，实现mysql（duplicateKeyUpdate,insert into ignore）转换成 merge into
- [hardcode] some hardcode for mysql sql convert to dm sql
- [pom] some lib upgrade



# 2026-10-28
构建arm启动包

```bash
docker run -it -d \
--name mycat-builder \
-v /Users/xxx/.m2:/root/.m2 \
-v /Users/xxx/soft/jdk/jdk1.8.0_431:/root/jdk1.8.0_431 \
-v /Users/xxx/maven/apache-maven-3.6.3:/root/apache-maven-3.6.3 \
-v /Users/xxx/github/Mycat-Server:/root/Mycat-Server \
ubuntu:20.04 bash

docker exec -it mycat-builder bash

export MVN_HOME=/root/apache-maven-3.6.3
export JAVA_HOME=/root/jdk1.8.0_431
export PATH=$PATH:$MVN_HOME/bin:$JAVA_HOME/bin
mvn -s /root/.m2/settings.xml -Dmaven.test.skip=true clean package

```