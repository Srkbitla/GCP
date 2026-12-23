name         = 'Srk'   #String
age          = 28      #Interger
height       = 5.2     #Float
is_student   = True    #Boolean
marks        = None    #None Type

print(type(name))   #To find the data type of value
print(name)         #Print the varaible value



string = 'Shivaramakrishna'

char_count = {}

for char in string:
    char_count[char] = char_count.get(char, 0) + 1

for char, count in char_count.items():
    if count > 1:
        print(char, count)