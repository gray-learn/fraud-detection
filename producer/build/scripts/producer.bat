@rem
@rem Copyright 2015 the original author or authors.
@rem
@rem Licensed under the Apache License, Version 2.0 (the "License");
@rem you may not use this file except in compliance with the License.
@rem You may obtain a copy of the License at
@rem
@rem      https://www.apache.org/licenses/LICENSE-2.0
@rem
@rem Unless required by applicable law or agreed to in writing, software
@rem distributed under the License is distributed on an "AS IS" BASIS,
@rem WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
@rem See the License for the specific language governing permissions and
@rem limitations under the License.
@rem
@rem SPDX-License-Identifier: Apache-2.0
@rem

@if "%DEBUG%"=="" @echo off
@rem ##########################################################################
@rem
@rem  producer startup script for Windows
@rem
@rem ##########################################################################

@rem Set local scope for the variables with windows NT shell
if "%OS%"=="Windows_NT" setlocal

set DIRNAME=%~dp0
if "%DIRNAME%"=="" set DIRNAME=.
@rem This is normally unused
set APP_BASE_NAME=%~n0
set APP_HOME=%DIRNAME%..

@rem Resolve any "." and ".." in APP_HOME to make it shorter.
for %%i in ("%APP_HOME%") do set APP_HOME=%%~fi

@rem Add default JVM options here. You can also use JAVA_OPTS and PRODUCER_OPTS to pass JVM options to this script.
set DEFAULT_JVM_OPTS=

@rem Find java.exe
if defined JAVA_HOME goto findJavaFromJavaHome

set JAVA_EXE=java.exe
%JAVA_EXE% -version >NUL 2>&1
if %ERRORLEVEL% equ 0 goto execute

echo. 1>&2
echo ERROR: JAVA_HOME is not set and no 'java' command could be found in your PATH. 1>&2
echo. 1>&2
echo Please set the JAVA_HOME variable in your environment to match the 1>&2
echo location of your Java installation. 1>&2

goto fail

:findJavaFromJavaHome
set JAVA_HOME=%JAVA_HOME:"=%
set JAVA_EXE=%JAVA_HOME%/bin/java.exe

if exist "%JAVA_EXE%" goto execute

echo. 1>&2
echo ERROR: JAVA_HOME is set to an invalid directory: %JAVA_HOME% 1>&2
echo. 1>&2
echo Please set the JAVA_HOME variable in your environment to match the 1>&2
echo location of your Java installation. 1>&2

goto fail

:execute
@rem Setup the command line

set CLASSPATH=%APP_HOME%\lib\producer-1.0.0-SNAPSHOT.jar;%APP_HOME%\lib\common-1.0.0-SNAPSHOT.jar;%APP_HOME%\lib\kafka-streams-avro-serde-8.1.0.jar;%APP_HOME%\lib\kafka-avro-serializer-8.1.0.jar;%APP_HOME%\lib\kafka-schema-serializer-8.1.0.jar;%APP_HOME%\lib\kafka-schema-registry-client-8.1.0.jar;%APP_HOME%\lib\kafka-clients-4.2.0.jar;%APP_HOME%\lib\javalin-6.7.0.jar;%APP_HOME%\lib\avro-schemas-1.0.0-SNAPSHOT.jar;%APP_HOME%\lib\logback-classic-1.5.18.jar;%APP_HOME%\lib\logredactor-1.0.13.jar;%APP_HOME%\lib\common-utils-8.1.0.jar;%APP_HOME%\lib\websocket-jetty-server-11.0.25.jar;%APP_HOME%\lib\jetty-webapp-11.0.25.jar;%APP_HOME%\lib\websocket-servlet-11.0.25.jar;%APP_HOME%\lib\jetty-servlet-11.0.25.jar;%APP_HOME%\lib\jetty-security-11.0.25.jar;%APP_HOME%\lib\websocket-core-server-11.0.25.jar;%APP_HOME%\lib\jetty-server-11.0.25.jar;%APP_HOME%\lib\avro-1.12.1.jar;%APP_HOME%\lib\httpclient5-5.5.jar;%APP_HOME%\lib\websocket-jetty-common-11.0.25.jar;%APP_HOME%\lib\websocket-core-common-11.0.25.jar;%APP_HOME%\lib\jetty-http-11.0.25.jar;%APP_HOME%\lib\jetty-io-11.0.25.jar;%APP_HOME%\lib\jetty-xml-11.0.25.jar;%APP_HOME%\lib\jetty-util-11.0.25.jar;%APP_HOME%\lib\slf4j-api-2.0.17.jar;%APP_HOME%\lib\micrometer-registry-prometheus-1.16.0.jar;%APP_HOME%\lib\jackson-dataformat-csv-2.20.0.jar;%APP_HOME%\lib\jackson-datatype-jdk8-2.20.0.jar;%APP_HOME%\lib\jackson-core-2.20.0.jar;%APP_HOME%\lib\jackson-databind-2.20.0.jar;%APP_HOME%\lib\zstd-jni-1.5.6-10.jar;%APP_HOME%\lib\lz4-java-1.10.1.jar;%APP_HOME%\lib\snappy-java-1.1.10.7.jar;%APP_HOME%\lib\commons-compress-1.28.0.jar;%APP_HOME%\lib\guava-32.0.1-jre.jar;%APP_HOME%\lib\micrometer-core-1.16.0.jar;%APP_HOME%\lib\micrometer-observation-1.16.0.jar;%APP_HOME%\lib\micrometer-commons-1.16.0.jar;%APP_HOME%\lib\jspecify-1.0.0.jar;%APP_HOME%\lib\prometheus-metrics-core-1.4.2.jar;%APP_HOME%\lib\prometheus-metrics-tracer-common-1.4.2.jar;%APP_HOME%\lib\prometheus-metrics-exposition-formats-1.4.2.jar;%APP_HOME%\lib\kotlin-stdlib-jdk7-1.9.25.jar;%APP_HOME%\lib\kotlin-stdlib-1.9.25.jar;%APP_HOME%\lib\kotlin-stdlib-jdk8-1.9.25.jar;%APP_HOME%\lib\logback-core-1.5.18.jar;%APP_HOME%\lib\jackson-annotations-2.20.jar;%APP_HOME%\lib\commons-codec-1.19.0.jar;%APP_HOME%\lib\commons-io-2.20.0.jar;%APP_HOME%\lib\commons-lang3-3.18.0.jar;%APP_HOME%\lib\snakeyaml-2.0.jar;%APP_HOME%\lib\swagger-annotations-2.2.29.jar;%APP_HOME%\lib\failureaccess-1.0.1.jar;%APP_HOME%\lib\listenablefuture-9999.0-empty-to-avoid-conflict-with-guava.jar;%APP_HOME%\lib\jsr305-3.0.2.jar;%APP_HOME%\lib\checker-qual-3.33.0.jar;%APP_HOME%\lib\error_prone_annotations-2.18.0.jar;%APP_HOME%\lib\j2objc-annotations-2.8.jar;%APP_HOME%\lib\re2j-1.6.jar;%APP_HOME%\lib\logredactor-metrics-1.0.13.jar;%APP_HOME%\lib\minimal-json-0.9.5.jar;%APP_HOME%\lib\HdrHistogram-2.2.2.jar;%APP_HOME%\lib\LatencyUtils-2.0.3.jar;%APP_HOME%\lib\prometheus-metrics-exposition-textformats-1.4.2.jar;%APP_HOME%\lib\prometheus-metrics-model-1.4.2.jar;%APP_HOME%\lib\prometheus-metrics-config-1.4.2.jar;%APP_HOME%\lib\jetty-jakarta-servlet-api-5.0.2.jar;%APP_HOME%\lib\websocket-jetty-api-11.0.25.jar;%APP_HOME%\lib\httpcore5-h2-5.3.4.jar;%APP_HOME%\lib\httpcore5-5.3.4.jar;%APP_HOME%\lib\annotations-13.0.jar


@rem Execute producer
"%JAVA_EXE%" %DEFAULT_JVM_OPTS% %JAVA_OPTS% %PRODUCER_OPTS%  -classpath "%CLASSPATH%" com.frauddetection.producer.TransactionProducerApp %*

:end
@rem End local scope for the variables with windows NT shell
if %ERRORLEVEL% equ 0 goto mainEnd

:fail
rem Set variable PRODUCER_EXIT_CONSOLE if you need the _script_ return code instead of
rem the _cmd.exe /c_ return code!
set EXIT_CODE=%ERRORLEVEL%
if %EXIT_CODE% equ 0 set EXIT_CODE=1
if not ""=="%PRODUCER_EXIT_CONSOLE%" exit %EXIT_CODE%
exit /b %EXIT_CODE%

:mainEnd
if "%OS%"=="Windows_NT" endlocal

:omega
