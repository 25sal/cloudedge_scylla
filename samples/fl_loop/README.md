# Federated learning: ciclo probabilistico

Il modello usa un subprocess multi-istanza sequenziale di cardinalita 1, con
un'attivita client multi-istanza parallela di cardinalita 48. Il server viene
eseguito dopo la barriera dei client. Il gateway successivo torna al subprocess
con probabilita 0,9 oppure termina il processo con probabilita 0,1.

Non esiste un contatore dei round in questa configurazione. Il numero di round
ha valore atteso 10, ma una singola esecuzione puo avere qualsiasi numero
positivo di round; non esiste un limite superiore garantito. Le assegnazioni
client usano affinity hard verso la stessa attivita e indice multi-istanza.

La configurazione usa i 48 client eterogenei, il seed 42 e i carichi del modello
in `../federated_learning/`. Il test con questo seed ha completato 19 round:
912 avvii e completamenti client, 19 aggregazioni server, 48 risorse client
distinte, affinity stabile e una sola terminazione del processo. Ogni server e
partito dopo il completamento dei 48 client e ogni nuovo round dopo il server
precedente. Il tempo totale e 322012 secondi simulati. Il log XES e nella
directory `output_26_12_11_18_26_25_553/`.

I risultati dipendono da seed e probabilita; non rappresentano un test di
esattamente 10 round e non sono una misura di prestazioni su hardware reale.
