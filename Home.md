##Introduction
This wiki page depicts some details about the evaluation of Strider. Strider is a part of French national environmental project [WAVES FUI #17](http://www.waves-rsp.org). Strider is an adaptive distributed RDF stream processing engine based on Spark Streaming and Kafka, it provides a much higher throughput than the state of the art RDF Stream Processing (RSP) engines. 

To support real-time RDF stream processing, we propose a set of lexical rules to extend traditional SPARQL query. User can either run the query programmatically or by following the predefined grammars. **E.g.,**

    STREAMING {
    WINDOW [10000 MILLISECONDS]
    SLIDE [2 SECONDS]
    BATCH [1 SECONDS]
    }
    REGISTER {
        QUERYID [QUERY_1]
        SPARQL [
        select ?s ?o1
        where {
        ?s <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?o ;
           <http://purl.oclc.org/NET/ssnx/ssn/isProducedBy> ?o1 .
        }]
    }
    REGISTER {
        QUERYID [QUERY_2]
        SPARQL [
        select ?s ?o1 ?o2 ?o3 ?o4 ?o5
        where {
         {
          ?s <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?o ;
             <http://purl.oclc.org/NET/ssnx/ssn/isProducedBy> ?o1 ; 
             <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o2 .
          }
         union
         {
          ?o2 <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?o3 ;
              <http://purl.oclc.org/NET/ssnx/ssn/startTime> ?o4 ;
              <http://data.nasa.gov/qudt/owl/qudt/numericValue> ?o5 .
          }
         }]
    }
 
+ **"STREAMING"** clause initializes the configuration of stream context, i.e. the Spark Streaming Context. "WINDOW", "SLIDE", "BATCH" specify the parameters of the windowing operator. 


+ **"REGISTRY"** clause dictates the SPARQL query need to be processed. Each continuous SPARQL query is assigned to a unique query ID. Strider allows users to registry multi queries at once, the engine will registry all the input queries in a thread pool. Then query execution performs asynchronously under a single Spark application (i.e. a single Spark context).
  

##Test Data and Queries

We list 6 queries which are involved in our evaluation. The data we used is the real world data from SUEZ (International Company in Water Treatment). **Due to the proprietary nature of the data, we can not distribute the datasets and will run our demonstration on one of its subset.** 

A sample of ontology:

<img src="https://github.com/renxiangnan/reference-vldb-demo-2017/blob/master/images/onto-waves.png" width="413" height="411">

An example of a waves event (the event here describes the sensor readings of chlorine observation):


    <http://ontology.waves.org/Observation_1352> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type><http://purl.oclc.org/NET/ssnx/ssn/ObservationValue> .
    <http://ontology.waves.org/Observation_1352> <http://purl.oclc.org/NET/ssnx/ssn/startTime> "2014-01-01T00:00:00.000+01:00"^^<http://www.w3.org/2001/XMLSchema#dateTime> .
    <http://ontology.waves.org/Observation_1352> <http://data.nasa.gov/qudt/owl/qudt/unit> <http://www.units.org/2016/unit#lh> .
    <http://ontology.waves.org/Observation_1352> <http://data.nasa.gov/qudt/owl/qudt/numericValue> "0.15"^^<http://www.w3.org/2001/XMLSchema#double> .
    <http://localhost:80/waves/stream/1i/39> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://purl.oclc.org/NET/ssnx/ssn/SensorOutput> .
    <http://localhost:80/waves/stream/1i/39> <http://purl.oclc.org/NET/ssnx/ssn/isProducedBy> <http://www.zone-waves.fr/2016/sensor#CPT_RESEAU_AVE_BURAGO_DI_MALGORA> .
    <http://localhost:80/waves/stream/1i/39> <http://purl.oclc.org/NET/ssnx/ssn/hasValue> <http://ontology.waves.org/Observation_1352> .

**Q1**

    STREAMING {
    WINDOW [20 SECONDS]
    SLIDE [20 SECONDS]
    BATCH [5 SECONDS]
    }
    REGISTER {
        QUERYID [QUERY_1]
        SPARQL [
        select ?s ?o1
        where {
        ?s <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?o ;
           <http://purl.oclc.org/NET/ssnx/ssn/isProducedBy> ?o1 .
        }]
    }

**Q2**

    STREAMING {
    WINDOW [20 SECONDS]
    SLIDE [20 SECONDS]
    BATCH [5 SECONDS]
    }
    REGISTER {
        QUERYID [QUERY_2]
        SPARQL [
        select ?s ?o1 ?o2 ?o3 ?o4 ?o5
        where {
         {
          ?s <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?o ;
             <http://purl.oclc.org/NET/ssnx/ssn/isProducedBy> ?o1 ; 
             <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o2 .
          }
         union
         {
          ?o2 <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?o3 ;
              <http://purl.oclc.org/NET/ssnx/ssn/startTime> ?o4 ;
              <http://data.nasa.gov/qudt/owl/qudt/numericValue> ?o5 .
          }
         }]
    }

**Q3**

    STREAMING {
    WINDOW [20 SECONDS]
    SLIDE [20 SECONDS]
    BATCH [5 SECONDS]
    }
    REGISTER {
        QUERYID [QUERY_3]
        SPARQL [
        select ?s ?o1 ?o2 ?o3 ?o4 ?o5 ?o6
        where {
        ?s <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?o ;
           <http://purl.oclc.org/NET/ssnx/ssn/isProducedBy> ?o1 ;
           <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o2 .
        ?o2 <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> ?o3 ;
            <http://purl.oclc.org/NET/ssnx/ssn/startTime> ?o4 ;
            <http://data.nasa.gov/qudt/owl/qudt/unit> ?o5 ;
            <http://data.nasa.gov/qudt/owl/qudt/numericValue> ?o6 .
        }]
    }


**Q4**

    STREAMING {
    WINDOW [20 SECONDS]
    SLIDE [20 SECONDS]
    BATCH [5 SECONDS]
    }
    REGISTER {
        QUERYID [QUERY_4]
        SPARQL [
        select ?s ?o1 ?o2 ?o3
        where {
        ?s <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o1 ;
           <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o2 ;
           <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o3 .
        }]
    }

**Q5**

    STREAMING {
    WINDOW [20 SECONDS]
    SLIDE [20 SECONDS]
    BATCH [5 SECONDS]
    }
    REGISTER {
        QUERYID [QUERY_5]
        SPARQL [
        PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
        select ?s ?o1 ?o2 ?o3
        where {
        ?s <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o1 ;
           <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o2 ;
           <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o3 .
        ?o1 rdf:type <http://www.cuahsi.org/waterML/flow> .
        ?o2 rdf:type <http://www.cuahsi.org/waterML/temperature> .
        ?o3 rdf:type <http://www.cuahsi.org/waterML/chlorine> .
        }]
    }



**Q6**

    STREAMING {
    WINDOW [20 SECONDS]
    SLIDE [20 SECONDS]
    BATCH [5 SECONDS]
    }
    REGISTER {
        QUERYID [QUERY_6]
        SPARQL [
        PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
        select ?o11 ?o21 ?o31
        where { 
        ?s <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o1 ;
           <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o2 ;
           <http://purl.oclc.org/NET/ssnx/ssn/hasValue> ?o3 .
        ?o1 rdf:type <http://www.cuahsi.org/waterML/flow> ;
            <http://data.nasa.gov/qudt/owl/qudt/numericValue> ?o11 .
        ?o2 rdf:type <http://www.cuahsi.org/waterML/temperature> ;
            <http://data.nasa.gov/qudt/owl/qudt/numericValue> ?o21 .
        ?o3 rdf:type <http://www.cuahsi.org/waterML/chlorine> ;
            <http://data.nasa.gov/qudt/owl/qudt/numericValue> ?o31 .
        }]
    }



**Q7 (involves inference feature)**

    STREAMING {
    WINDOW [10000 MILLISECONDS]
    SLIDE [2 SECONDS]
    BATCH [1 SECONDS]
    }
    REGISTER {
        QUERYID [QUERY_7]
        SPARQL [
        select    ?x ?pressure
        where 
        {
        ?x ssn:isProducedBy ?s; 
           ssn:hasValue ?pm.
        ?pm qudt:numericValue ?pressure.
        ?s type Sensor2.
       }]
    }



##Evaluation Results
We deploy Strider on Amazon EC2 to support the evaluation. We configure a small cluster of EMR which contains 1 driver node (instance of c4.xlarge, 4 cores, Xmx = 4.5g), 3 worker nodes (instance of c4.xlarge, 4 cores, Xmx = 4.5g), 1 Kafka broker node (instance of m4.xlarge, 4 cores, 16g memory), and 1 Zookeeper node (instance of t2.xlarge, 4 cores, 8g memory). Practically the Kafka and Zookeeper nodes do not concern any computation for query processing, they just provide basic data feeding.  

<img src="https://github.com/renxiangnan/reference-vldb-demo-2017/blob/master/images/perf_q5.png">


##Graphical Interface
Strider gives an user-fridenly graphical interface to simplify the utilization and deployment. 

![](https://github.com/renxiangnan/reference-vldb-demo-2017/blob/master/images/Fig1.png)
![](https://github.com/renxiangnan/reference-vldb-demo-2017/blob/master/images/Fig2.png)