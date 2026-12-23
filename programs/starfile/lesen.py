import sys
a,b=map(int,sys.argv[1:])
rows=open('werte.txt',encoding='ascii').read().splitlines()
if not 0<=a<=b<len(rows):raise ValueError('page range')
for j in range(a,b+1):print(rows[j])
