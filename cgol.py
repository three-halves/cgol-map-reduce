from pyspark.sql import SparkSession
import shutil

BOARD_SIZE = (32, 32)
SIM_STEP_COUNT: int = 8
# moore neighborhood
NEIGBORHOOD_OFFSETS = [
    (0, 1),
    (-1, 1),
    (-1, 0),
    (-1, -1),
    (0, -1),
    (1, -1),
    (1, 0),
    (1, 1)
] 

# Returns a dict of {(x, y), cell state}
def cells_from_board_text(input: str) -> dict[(int, int), bool]:
    d: dict[(int, int), bool] = {}
    y = 0
    for line in input.splitlines():
        x = 0
        for char in line.split(' '):
            d[x, y] = bool(int(char))
            x += 1
        y += 1
    return d

# handles wrapping of coordinate values since board is finite
def get_cell_value(x: int, y: int, cells) -> bool:
    _x = x % BOARD_SIZE[0]
    _y = y % BOARD_SIZE[1]

    return cells_dict[(_x, _y)]

# implementation of CGOL game rules
def do_game_rules(cell_state: bool, alive_count: int) -> bool:
    if cell_state:
        # overpopulation
        if alive_count > 3: return False
        # survive
        elif alive_count == 2 or alive_count == 3: return True
        # underpopulation
        elif alive_count < 2: return False
    else:
        # reproduction
        if alive_count == 3: return True
        else: return False

if __name__ == "__main__":
    shutil.rmtree("cgol.output")
    # create Spark context with necessary configuration
    ss = SparkSession.builder.appName("sc_pp_cls").getOrCreate()
    sc = ss.sparkContext

    # Read initial board state from text file
    # Board state is stored in a dictionary where each key is
    # The cells (x,y) and the key is the cells state (as a bool)
    initial_board_text = open("initial_state.txt", "r")
    cells_dict = cells_from_board_text(initial_board_text.read())
    initial_board_text.close()

    # MapReduce for each step of the sim
    for i in range(SIM_STEP_COUNT):  
        rdd = sc.parallelize(cells_dict)
        # == MAPPER ==
        # Map each cell coordinate to ((cell coord, cell state), state of a neighbor cell)
        rdd = rdd.flatMap(lambda c: 
                    list(map(lambda o: 
                        ((c, get_cell_value(c[0], c[1], cells_dict)), 
                        get_cell_value(c[0] + o[0], c[1] + o[1], cells_dict)), NEIGBORHOOD_OFFSETS))
                    )
        
        # == REDUCER ==
        # Group by the key (cell coordinate, cell state) with a list of all neigbor states as the value
        # state represented as true and false, which int cast to 1 and 0
        # emit (cell coordinate, cell state), alive neigbor count))
        rdd = rdd.reduceByKey(lambda a, b: int(a) + int(b))
        
        # emit (cell coordinate, cell state) based on game rules
        rdd = rdd.map(lambda c: (c[0][0], do_game_rules(c[0][1], c[1])))

        # re-collect as dictionary for the next step, 
        # so mapper can do neighbor lookups 
        cells_dict = rdd.collectAsMap()

    # save the counts to output
    rdd.saveAsTextFile("cgol.output")
    
    # print output for verification
    d = rdd.collectAsMap()
    arr: list[list[int]] = [[0] * BOARD_SIZE[0] for i in range(BOARD_SIZE[0])]
    for k, v in d.items():
        arr[k[1]][k[0]] = int(v)

    for a in arr:
        print(*a, sep=' ')