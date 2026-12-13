#!/bin/sh
# Affiche le contenu du dossier offsets/ d'un checkpoint Structured Streaming et le dernier fichier.
CK=${1:-silver_orders_clean}
DIR=local/lake/checkpoints/$CK
echo "== $DIR/offsets/"
mc ls $DIR/offsets/
LAST=$(mc ls $DIR/offsets/ | awk '{print $NF}' | grep -E '^[0-9]+$' | sort -n | tail -1)
echo "== dernier fichier d'offsets : $LAST"
mc cat $DIR/offsets/$LAST
echo
echo "== commits/"
mc ls $DIR/commits/ | tail -5