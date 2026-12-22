from lab.session import creer_session
from lab.niveau1 import lire_etablissements, actifs_avec_departement, compter_par_departement

spark = creer_session()
df = actifs_avec_departement(lire_etablissements(spark))
compter_par_departement(df).explain()