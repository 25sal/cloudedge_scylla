# Federated learning: esempio Scylla

`federated_learning.bpmn` e il modello compatto con subprocess e
multi-istanze, configurato da `federated_learning.config.xml`. Il supporto
multi-istanza e sperimentale.

Il modello simula un cohort unico con **48 client (8 repliche per ciascuno dei
6 profili hardware)** e **10 round**. Un solo processo BPMN genera un token per
client a ogni round; i 48 task di training sono eseguiti in parallelo. La
barriera multi-istanza attende tutti i client prima dell'aggregazione server.
Dopo l'aggregazione parte il round successivo; il decimo termina il processo.

La regola di affinity hard del client fa riferimento alla stessa attivita:
una volta assegnata una risorsa a un indice multi-istanza, richiede la stessa
risorsa nei round successivi. Il server non ha una regola di affinity tra round.

Un'esecuzione del modello compatto con seed 42 ha prodotto 480 avvii e 480
completamenti client, 10 aggregazioni e un completamento del processo. Il log
conferma 48 risorse client distinte, la stessa risorsa per ogni indice nei 10
round e l'ordine delle barriere. Il tempo totale e 169480 secondi simulati;
ogni round dura 16948 secondi, di cui 352 per l'aggregazione. Gli eventi XES
multi-istanza riportano l'indice zero-based in `scylla:multiInstanceIndex`.
Questa verifica riguarda il modello di esempio, non tutti i possibili BPMN:
attivazioni concorrenti della stessa attivita multi-istanza, cancellazioni e
subprocess multi-istanza paralleli non sono ancora supportati o verificati.

## Assunzioni

- Ogni profilo hardware del dataset e replicato otto volte, mantenendo identiche
  le capacita delle repliche. I client di ciascun profilo condividono i valori
  originali di CPU e rete.
- I cinque primi record del database e il Redmi di riferimento formano i sei
  profili. I modelli e le capacita sono associati tramite gli ID nel database:
  lo script che crea il database carica separatamente le due tracce, quindi
  questa associazione non dimostra che capacita e modello corrispondano allo
  stesso dispositivo originale.
- Come nel generatore originale, `computation * 10e6` e interpretato come
  velocita relativa in istruzioni/s; non e una misura fisica di istruzioni/s.
  Il tempo medio delle righe `total` e convertito da millisecondi a secondi
  prima di calcolare le istruzioni del task client.
- La comunicazione FedScale e interpretata, per ipotesi, come kbit/s e convertita
  in MB/s dividendo per 8000, con velocita simmetriche in invio e ricezione.
  Ogni client invia 0,04 MB. Il server riceve 1,92 MB per round e svolge il
  carico di aggregazione per 48 aggiornamenti.
- Il server ipotetico ha nominalmente 50 miliardi di istruzioni/s e 100 MB/s.
  Con la scala temporale della simulazione, XML usa 500 milioni di
  istruzioni/s e 1 MB/s. Il suo carico per aggiornamento e il 10% di quello del
  client: `10e-2` e interpretato come frazione, non come 0,1 istruzioni fisiche.
- Un secondo simulato equivale a 0,01 secondi reali; le velocita vengono scalate
  di conseguenza, per limitare la troncatura dei tempi di Scylla. CPU e rete
  sono sommate (`softmaxExponent=1`). Non sono modellati la distribuzione
  iniziale del modello, un server parallelo, la comunicazione tra client o
  round asincroni.

## Esecuzione

Usare insieme `federated_learning.bpmn`, `federated_learning.config.xml` e
`federated_learning.global.xml` con Scylla e i plugin `resourcecost` e
`affinity`. La configurazione crea un solo processo (un cohort) con 10 round.

## Esperimenti di scalabilita

I risultati in `scalability_results/` sono ottenuti dal modello compatto,
variando soltanto la cardinalita dei client, il numero di risorse e il carico
del server. Le prove usano rispettivamente 8, 16 e 32 repliche per ciascuno dei
sei profili, con 10 round e seed 42. CPU e traffico di aggregazione del server
crescono proporzionalmente al numero di client.

Con Scylla compilato e le dipendenze in `target/libs/` (ad esempio con
`mvn -o -DskipTests package`), si possono ripetere le prove da root del
repository in una nuova directory, senza sovrascrivere i risultati esistenti:

```sh
python3 samples/federated_learning/run_scalability.py run --output /tmp/federated-learning-new
```

Per rigenerare i grafici e i CSV dai log presenti usare
`python3 samples/federated_learning/run_scalability.py analyze`. Il comando
`prepare --output /tmp/federated-learning-new` genera solo gli input; Scylla
puo quindi essere avviato separatamente per ciascuna directory. Il validatore
richiede 10 round completi, 48/96/192 risorse distinte, affinity stabile per
indice, barriere ordinate e completamento del processo. Lo script usa solo la
libreria standard Python.

I grafici SVG distinguono:

- `heterogeneous_clients.svg`: durata media del training per profilo hardware;
- `profile_idle.svg`: attesa media alla barriera per profilo hardware;
- `round_duration.svg`: durata end-to-end del round, dal primo avvio client
  al completamento dell'aggregazione;
- `server_observed_round.svg`: tempo tra completamenti successivi del server;
  per il primo round, dal suo avvio al completamento del server;
- `server_duration.svg`: durata del task di aggregazione, misurata dagli eventi
  start/complete del server nel log XES;
- `barrier_idle.svg`: attesa media per client tra fine training e avvio del
  server, dovuta alla barriera;
- `scalability.svg`: durata totale dell'applicazione.

I CSV `client_rounds.csv`, `rounds.csv` e `scalability.csv` contengono le
misure sottostanti. I tempi sono secondi simulati (Scylla registra timestamp
con risoluzione di un secondo), non tempi reali di esecuzione. Nel run di
riferimento la durata totale e stata 169480, 173000 e 180050 secondi simulati
per 48, 96 e 192 client; la durata media del task server per round e stata
rispettivamente 352, 704 e 1409 secondi. Il client piu lento resta il collo di
bottiglia della fase parallela: raddoppiare e quadruplicare i client aumenta
principalmente il lavoro server e l'attesa totale alla barriera, non la durata
del client piu lento. Sono risultati del modello e delle sue ipotesi, non una
previsione di hardware reale.
