# Mes réponses : labo E3

## Avant de coder

1. `df.filter(...).select(...)` seul : que calcule Spark ? Et après `.count()` ?

Spark ne calcule rien, il calcule uniquement apres une transformation comme count() par exemeple.

2. `filter` et `groupBy` : quelle différence pour le déplacement des données ?

Il n'y a pas de Exchange pour filter alors que oui por groupby.

3. 40 000 lignes : Spark est-il le bon outil ? Qu'est-ce qui te ferait changer d'avis ?

Pas forcément car le volume de données est faible. Par contre si elles ont pour vocation de grossir why not.

## Après le niveau 1

4. Pourquoi un schéma explicite plutôt que `inferSchema` ?

Car inferSchema peux mal effectuer le typage de certaines colonnes.

5. Pourquoi Parquet plutôt que CSV ? À quoi sert `partitionBy` ?

On privilegie le parquet car il est plus rapide a lire et on peut faire du partition pruning avec. PartitionBy sert a diviser le fichier parquet en fonction de ce que l'on choisi comme partition(departemet ici).

6. Colle la ligne `Exchange` de ton plan. Que représente-t-elle ?

Cette ligne represente le passage d'un stage à un autre, Spark redistribue les données entre les partitions du dataframe.

## Après le niveau 2

7. Qu'est-ce qui change dans le plan entre `SortMergeJoin` et `BroadcastHashJoin` ? Quand la diffusion est-elle une mauvaise idée ?

SortMergeJoin provoque deux Exchange avec shuffle (un pour chaque table) car il redistribue chaque table en fonction de la clé. Pour le BroadCastHashJoin au lieu de redistribuer les deux tables, Spark diffuse une copie de la petite table aux executors qui traitent la grande table, il y a pas de shuffle mais un broadcast exchange. Le broadcast devient une mauvaise idée lorsque la table est trop volumineuse pour etre diffusée ou le nombre d'executors est trop elevée (chaquze table est copiée sur un executor).

8. Pourquoi 200 partitions de shuffle est une mauvaise valeur ici ? Et sur 3,7 millions de lignes ?

Chaque partition dois gerer entre quelques dizaines  a 200 Mo de données, donc tout depend du poids du dataset, ici en locurrence pour 40K lignes nous avons 1,7Mo de données ce qui fait pour 200 partitions 8,5ko ce qui est trop petit et peut provoquer une qugmentation du coup de gestion de spark inutielemnt.Pour 3,7M de lignes soit 157Mo de données on aurait que 800ko par partition ce qui reste plus conséquent mais encore trop peu.

## Après le niveau 3

9. Pourquoi pas de `collect()` ? Pourquoi un seul fichier de sortie ?

10. Une fenêtre (`row_number`) plutôt qu'un `groupBy` + `max` : qu'est-ce que ça change ?

## Question d'entretien

> « Un job Spark qui tournait en 10 minutes en met maintenant 2 heures. Comment diagnostiques-tu ? »

Ta réponse (5 lignes maximum) :
