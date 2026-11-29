
@echo off
echo Running Student Academic Performance Analysis...

scala-cli run src/main/scala/StudentAcademicPerformanceAnalysis.scala --server=false --java-opt=--add-opens=java.base/java.nio=ALL-UNNAMED --java-opt=--add-opens=java.base/java.lang.invoke=ALL-UNNAMED --java-opt=--add-opens=java.base/java.util=ALL-UNNAMED

pause
